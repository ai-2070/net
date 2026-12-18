//! Snapshot diff: compares two [`TypegenSnapshot`]s and surfaces tool
//! additions / removals plus per-tool schema evolution, flagging changes
//! that could break existing callers.
//!
//! BREAKING heuristics (conservative — anything that could plausibly break
//! a caller): a tool removed, a required field added, an optional field
//! made required, a field's type changed, an enum value removed, a nullable
//! field made non-nullable, an output field removed.
//!
//! Described nRPC services are compared the same way, by service name. A
//! change of contract is reported, and a change of codec is BREAKING: a
//! caller built for the old one cannot read the bodies.

use serde::Serialize;

use super::schema::{self, Additional, ObjectSchema, Schema};
use super::{ServiceRecord, TypegenSnapshot};
use net_sdk::tool::ToolDescriptor;

/// Full comparison result.
#[derive(Debug, Serialize)]
pub(super) struct DiffReport {
    pub added: Vec<ToolRef>,
    pub removed: Vec<ToolRef>,
    pub changed: Vec<ToolChange>,
    /// Described services only in the newer snapshot. This and the two
    /// fields below are omitted when empty, so a diff of snapshots that
    /// hold no service is what it was before services existed.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub services_added: Vec<ServiceRef>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub services_removed: Vec<ServiceRef>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub services_changed: Vec<ServiceChange>,
    pub breaking_count: u64,
}

#[derive(Debug, Serialize)]
pub(super) struct ServiceRef {
    pub service: String,
    pub contract: Option<String>,
}

#[derive(Debug, Serialize)]
pub(super) struct ServiceChange {
    pub service: String,
    pub from_contract: Option<String>,
    pub to_contract: Option<String>,
    pub changes: Vec<Change>,
}

#[derive(Debug, Serialize)]
pub(super) struct ToolRef {
    pub tool_id: String,
    pub version: String,
}

#[derive(Debug, Serialize)]
pub(super) struct ToolChange {
    pub tool_id: String,
    pub from_version: String,
    pub to_version: String,
    pub changes: Vec<Change>,
}

#[derive(Debug, Serialize)]
pub(super) struct Change {
    /// Dotted path, e.g. `input.max_results`.
    pub path: String,
    /// Human description of the change.
    pub detail: String,
    pub breaking: bool,
}

/// Compare `from` → `to`.
pub(super) fn diff(from: &TypegenSnapshot, to: &TypegenSnapshot) -> DiffReport {
    let old = index(&from.descriptors);
    let new = index(&to.descriptors);

    let mut added = Vec::new();
    let mut removed = Vec::new();
    let mut changed = Vec::new();

    for (id, d) in &new {
        if !old.contains_key(id) {
            added.push(ToolRef {
                tool_id: d.tool_id.clone(),
                version: d.version.clone(),
            });
        }
    }
    for (id, d) in &old {
        if !new.contains_key(id) {
            removed.push(ToolRef {
                tool_id: d.tool_id.clone(),
                version: d.version.clone(),
            });
        }
    }
    for (id, old_d) in &old {
        if let Some(new_d) = new.get(id) {
            let changes = changes_between(old_d, new_d);
            if !changes.is_empty() {
                changed.push(ToolChange {
                    tool_id: old_d.tool_id.clone(),
                    from_version: old_d.version.clone(),
                    to_version: new_d.version.clone(),
                    changes,
                });
            }
        }
    }

    added.sort_by(|a, b| a.tool_id.cmp(&b.tool_id));
    removed.sort_by(|a, b| a.tool_id.cmp(&b.tool_id));
    changed.sort_by(|a, b| a.tool_id.cmp(&b.tool_id));

    let (services_added, services_removed, services_changed) =
        diff_services(&from.services, &to.services);

    // A removed tool breaks every caller that still invokes it, so each
    // removal counts toward the gate alongside surviving tools' changes.
    // A service that is no longer described counts the same way: what was
    // generated from it is no longer backed by anything.
    let breaking_count = removed.len() as u64
        + services_removed.len() as u64
        + changed
            .iter()
            .flat_map(|c| &c.changes)
            .chain(services_changed.iter().flat_map(|c| &c.changes))
            .filter(|c| c.breaking)
            .count() as u64;

    DiffReport {
        added,
        removed,
        changed,
        services_added,
        services_removed,
        services_changed,
        breaking_count,
    }
}

/// Compare two snapshots' described services, by name.
fn diff_services(
    from: &[ServiceRecord],
    to: &[ServiceRecord],
) -> (Vec<ServiceRef>, Vec<ServiceRef>, Vec<ServiceChange>) {
    let index = |records: &[ServiceRecord]| -> std::collections::BTreeMap<String, ServiceRecord> {
        records
            .iter()
            .map(|r| (r.service.clone(), r.clone()))
            .collect()
    };
    let reference = |r: &ServiceRecord| ServiceRef {
        service: r.service.clone(),
        contract: r.contract.clone(),
    };
    let (old, new) = (index(from), index(to));

    // BTreeMap iteration keeps all three lists in name order.
    let added = new
        .values()
        .filter(|r| !old.contains_key(&r.service))
        .map(reference)
        .collect();
    let removed = old
        .values()
        .filter(|r| !new.contains_key(&r.service))
        .map(reference)
        .collect();
    let changed = old
        .values()
        .filter_map(|old_r| {
            let new_r = new.get(&old_r.service)?;
            let changes = service_changes_between(old_r, new_r);
            (!changes.is_empty()).then(|| ServiceChange {
                service: old_r.service.clone(),
                from_contract: old_r.contract.clone(),
                to_contract: new_r.contract.clone(),
                changes,
            })
        })
        .collect();
    (added, removed, changed)
}

fn service_changes_between(old: &ServiceRecord, new: &ServiceRecord) -> Vec<Change> {
    let label = |value: &Option<String>| value.clone().unwrap_or_else(|| "none".into());
    let mut changes = Vec::new();

    // The contract is the provider's own statement that the contract
    // moved. It is reported, and what actually breaks a caller is found
    // in the schemas below.
    if old.contract != new.contract {
        changes.push(Change {
            path: "contract".into(),
            detail: format!("{} → {}", label(&old.contract), label(&new.contract)),
            breaking: false,
        });
    }
    if old.codec != new.codec {
        changes.push(Change {
            path: "codec".into(),
            detail: format!("{} → {}", label(&old.codec), label(&new.codec)),
            breaking: true,
        });
    }
    diff_schema_field(
        "input",
        &old.input_schema,
        &new.input_schema,
        true,
        &mut changes,
    );
    diff_schema_field(
        "output",
        &old.output_schema,
        &new.output_schema,
        false,
        &mut changes,
    );
    changes
}

/// Index descriptors by `tool_id` (last wins if a snapshot carries multiple
/// versions of the same id — multi-version diffing is out of initial scope).
fn index(descriptors: &[ToolDescriptor]) -> std::collections::BTreeMap<String, &ToolDescriptor> {
    descriptors.iter().map(|d| (d.tool_id.clone(), d)).collect()
}

fn changes_between(old: &ToolDescriptor, new: &ToolDescriptor) -> Vec<Change> {
    let mut changes = Vec::new();

    if old.version != new.version {
        changes.push(Change {
            path: "version".into(),
            detail: format!("{} → {}", old.version, new.version),
            breaking: false,
        });
    }
    if old.description != new.description {
        changes.push(Change {
            path: "description".into(),
            detail: "description text changed".into(),
            breaking: false,
        });
    }
    if old.tags != new.tags {
        changes.push(Change {
            path: "tags".into(),
            detail: format!("{:?} → {:?}", old.tags, new.tags),
            breaking: false,
        });
    }

    diff_schema_field(
        "input",
        &old.input_schema,
        &new.input_schema,
        true,
        &mut changes,
    );
    diff_schema_field(
        "output",
        &old.output_schema,
        &new.output_schema,
        false,
        &mut changes,
    );

    changes
}

/// Diff one schema slot (input or output). `is_input` tunes the
/// removed-field breaking heuristic (removing an output field breaks
/// consumers; removing an input field generally doesn't).
fn diff_schema_field(
    label: &str,
    old: &Option<String>,
    new: &Option<String>,
    is_input: bool,
    out: &mut Vec<Change>,
) {
    match (old, new) {
        (None, None) => {}
        (Some(_), None) => out.push(Change {
            path: label.into(),
            detail: "schema removed".into(),
            breaking: !is_input, // output schema removal weakens consumer typing
        }),
        (None, Some(_)) => out.push(Change {
            path: label.into(),
            detail: "schema added".into(),
            breaking: false,
        }),
        (Some(o), Some(n)) => {
            let (Ok(op), Ok(np)) = (schema::parse_for_diff(o), schema::parse_for_diff(n)) else {
                // Unparseable on either side — report a coarse change.
                if o != n {
                    out.push(Change {
                        path: label.into(),
                        detail: "schema changed (not structurally compared)".into(),
                        breaking: true,
                    });
                }
                return;
            };
            match (&op.root, &np.root) {
                (Schema::Object(oo), Schema::Object(no)) => {
                    diff_objects(label, oo, no, is_input, out)
                }
                (a, b) => {
                    if canonical(a) != canonical(b) {
                        out.push(Change {
                            path: label.into(),
                            detail: format!("type {} → {}", canonical(a), canonical(b)),
                            breaking: true,
                        });
                    }
                }
            }
        }
    }
}

fn diff_objects(
    label: &str,
    old: &ObjectSchema,
    new: &ObjectSchema,
    is_input: bool,
    out: &mut Vec<Change>,
) {
    let old_fields: std::collections::BTreeMap<&str, &Schema> = old
        .properties
        .iter()
        .map(|(k, v)| (k.as_str(), v))
        .collect();
    let new_fields: std::collections::BTreeMap<&str, &Schema> = new
        .properties
        .iter()
        .map(|(k, v)| (k.as_str(), v))
        .collect();

    // Added / type / optionality changes.
    for (name, new_schema) in &new_fields {
        let path = format!("{label}.{name}");
        match old_fields.get(name) {
            None => {
                let required = new.required.contains(*name);
                out.push(Change {
                    path,
                    detail: if required {
                        "added (required)".into()
                    } else {
                        "added (optional)".into()
                    },
                    breaking: required, // a new required field breaks existing callers
                });
            }
            Some(old_schema) => {
                // Optionality.
                let was_req = old.required.contains(*name);
                let now_req = new.required.contains(*name);
                if !was_req && now_req {
                    out.push(Change {
                        path: path.clone(),
                        detail: "optional → required".into(),
                        breaking: true,
                    });
                } else if was_req && !now_req {
                    out.push(Change {
                        path: path.clone(),
                        detail: "required → optional".into(),
                        breaking: false,
                    });
                }
                // A field that is an inline object on both sides is compared
                // recursively, so a breaking change *inside* the nested object
                // (e.g. a required sub-field added) surfaces with a dotted
                // path. Null is stripped first so a *nullable* object field
                // (`object | null`) recurses too; its nullability transition is
                // reported alongside. (Objects behind a `$ref` stay shallow —
                // `Ref` is a leaf — so bump the tool version when evolving
                // `$defs`.)
                let (old_base, old_null) = strip_null(old_schema);
                let (new_base, new_null) = strip_null(new_schema);
                match (old_base, new_base) {
                    (Schema::Object(oo), Schema::Object(no)) => {
                        diff_objects(&path, oo, no, is_input, out);
                        if old_null && !new_null {
                            out.push(Change {
                                path,
                                detail: "nullable → non-nullable".into(),
                                breaking: true,
                            });
                        } else if !old_null && new_null {
                            out.push(Change {
                                path,
                                detail: "non-nullable → nullable".into(),
                                breaking: false,
                            });
                        }
                    }
                    // Type / nullability / enum.
                    _ => {
                        if let Some((detail, breaking)) = type_change(old_schema, new_schema) {
                            out.push(Change {
                                path,
                                detail,
                                breaking,
                            });
                        }
                    }
                }
            }
        }
    }

    // Removed fields.
    for name in old_fields.keys() {
        if !new_fields.contains_key(name) {
            out.push(Change {
                path: format!("{label}.{name}"),
                detail: "removed".into(),
                breaking: !is_input,
            });
        }
    }

    // Extra (unnamed) properties: admission and value type.
    if let Some((detail, breaking)) = additional_change(&old.additional, &new.additional, is_input)
    {
        out.push(Change {
            path: label.to_string(),
            detail,
            breaking,
        });
    }
}

/// What an object admits beyond its named properties.
enum Extras<'a> {
    /// `additionalProperties: false`.
    Closed,
    /// Any extra key with any value: `true`, absent (JSON Schema's default
    /// is open), or an untyped schema.
    Open,
    /// Extra keys whose values must match this schema.
    Typed(&'a Schema),
}

fn extras(a: &Additional) -> Extras<'_> {
    match a {
        Additional::Denied => Extras::Closed,
        Additional::Unspecified | Additional::Allowed => Extras::Open,
        Additional::Typed(t) if matches!(**t, Schema::Unknown) => Extras::Open,
        Additional::Typed(t) => Extras::Typed(t),
    }
}

fn additional_label(a: &Additional) -> String {
    match a {
        Additional::Unspecified => "unspecified".into(),
        Additional::Allowed => "true".into(),
        Additional::Denied => "false".into(),
        Additional::Typed(t) => canonical(t),
    }
}

/// Describe an `additionalProperties` change, or `None` when unchanged.
///
/// Admission is directional. On the input side a narrower admission breaks
/// callers that send extra keys (open → closed, open → typed, typed →
/// closed). On the output side a wider one breaks consumers that rely on
/// the closed shape (a generated Pydantic model with `extra="forbid"`
/// rejects the new keys). A change of the extras' value type is compared
/// like a field's type in either direction.
fn additional_change(old: &Additional, new: &Additional, is_input: bool) -> Option<(String, bool)> {
    let detail = || {
        format!(
            "additionalProperties {} → {}",
            additional_label(old),
            additional_label(new)
        )
    };
    let narrowed = match (extras(old), extras(new)) {
        (Extras::Closed, Extras::Closed) | (Extras::Open, Extras::Open) => {
            // Same admission; a relabelling (absent ↔ `true`) is listed
            // but changes nothing for a caller.
            return (additional_label(old) != additional_label(new)).then(|| (detail(), false));
        }
        (Extras::Typed(a), Extras::Typed(b)) => {
            let (what, breaking) = type_change(a, b)?;
            return Some((format!("additionalProperties: {what}"), breaking));
        }
        (Extras::Open, _) | (Extras::Typed(_), Extras::Closed) => true,
        (Extras::Closed, _) | (Extras::Typed(_), Extras::Open) => false,
    };
    Some((detail(), if is_input { narrowed } else { !narrowed }))
}

/// Describe a field-type change, or `None` when types are equivalent.
/// Handles nullability and enum widen/narrow specially so widening isn't
/// mis-flagged as breaking.
fn type_change(old: &Schema, new: &Schema) -> Option<(String, bool)> {
    let (old_base, old_null) = strip_null(old);
    let (new_base, new_null) = strip_null(new);

    // Membership and nullability are accumulated, not returned one at a
    // time: an enum widened while null is dropped is still BREAKING.
    let mut details: Vec<String> = Vec::new();
    let mut breaking = false;

    // Enum value set comparison (on the non-null base).
    if let (Schema::Enum(ov), Schema::Enum(nv)) = (old_base, new_base) {
        let removed: Vec<String> = ov
            .iter()
            .filter(|v| !nv.contains(v))
            .map(|v| v.to_string())
            .collect();
        let added: Vec<String> = nv
            .iter()
            .filter(|v| !ov.contains(v))
            .map(|v| v.to_string())
            .collect();
        if !removed.is_empty() {
            details.push(format!("enum value(s) removed: {}", removed.join(", ")));
            breaking = true;
        }
        if !added.is_empty() {
            details.push(format!("enum value(s) added: {}", added.join(", ")));
        }
    } else {
        let oc = canonical(old_base);
        let nc = canonical(new_base);
        if oc != nc {
            return Some((format!("type {oc} → {nc}"), true));
        }
    }

    if old_null && !new_null {
        details.push("nullable → non-nullable".into());
        breaking = true;
    } else if !old_null && new_null {
        details.push("non-nullable → nullable".into());
    }
    (!details.is_empty()).then(|| (details.join("; "), breaking))
}

/// Split a possibly-null union into `(base_schema, is_nullable)`.
fn strip_null(s: &Schema) -> (&Schema, bool) {
    if let Schema::Union(branches) = s {
        let has_null = branches
            .iter()
            .any(|b| matches!(b, Schema::Primitive(schema::Primitive::Null)));
        if has_null {
            let non_null: Vec<&Schema> = branches
                .iter()
                .filter(|b| !matches!(b, Schema::Primitive(schema::Primitive::Null)))
                .collect();
            if non_null.len() == 1 {
                return (non_null[0], true);
            }
            // Multi-branch nullable union: keep the whole thing as base but
            // report nullable.
            return (s, true);
        }
    }
    (s, false)
}

/// Language-neutral canonical type string for change detection / display.
fn canonical(s: &Schema) -> String {
    use schema::Primitive as P;
    match s {
        Schema::Primitive(P::String) => "string".into(),
        Schema::Primitive(P::Integer) => "integer".into(),
        Schema::Primitive(P::Number) => "number".into(),
        Schema::Primitive(P::Boolean) => "boolean".into(),
        Schema::Primitive(P::Null) => "null".into(),
        Schema::Array(inner) => format!("array<{}>", canonical(inner)),
        Schema::Tuple(items) => format!(
            "tuple<{}>",
            items.iter().map(canonical).collect::<Vec<_>>().join(", ")
        ),
        Schema::Object(_) => "object".into(),
        Schema::Enum(values) => format!(
            "enum[{}]",
            values
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Schema::Const(v) => format!("const({v})"),
        // Sort branch strings so member order is irrelevant: `string | null`
        // and `null | string` are the same type and mustn't diff as a change.
        Schema::Union(b) => {
            let mut parts: Vec<String> = b.iter().map(canonical).collect();
            parts.sort();
            parts.join(" | ")
        }
        Schema::Intersection(p) => {
            let mut parts: Vec<String> = p.iter().map(canonical).collect();
            parts.sort();
            parts.join(" & ")
        }
        Schema::Ref(n) => format!("ref:{n}"),
        Schema::Unknown => "unknown".into(),
    }
}

/// Render the report in the human text format.
pub(super) fn render_text(report: &DiffReport) -> String {
    let mut s = String::new();
    if !report.added.is_empty() {
        s.push_str(&format!("Added tools ({}):\n", report.added.len()));
        for t in &report.added {
            s.push_str(&format!("  - {} v{}\n", t.tool_id, t.version));
        }
        s.push('\n');
    }
    if !report.removed.is_empty() {
        s.push_str(&format!("Removed tools ({}):\n", report.removed.len()));
        for t in &report.removed {
            s.push_str(&format!(
                "  - {} v{}          [BREAKING]\n",
                t.tool_id, t.version
            ));
        }
        s.push('\n');
    }
    if !report.changed.is_empty() {
        s.push_str(&format!("Schema changes ({}):\n", report.changed.len()));
        for c in &report.changed {
            let ver = if c.from_version == c.to_version {
                format!("v{}", c.from_version)
            } else {
                format!("v{} → v{}", c.from_version, c.to_version)
            };
            s.push_str(&format!("  {} {ver}\n", c.tool_id));
            for ch in &c.changes {
                let flag = if ch.breaking {
                    "          [BREAKING]"
                } else {
                    ""
                };
                s.push_str(&format!("    - {}: {}{flag}\n", ch.path, ch.detail));
            }
        }
        s.push('\n');
    }
    let contract = |c: &Option<String>| match c {
        Some(c) => format!(" contract {c}"),
        None => String::new(),
    };
    if !report.services_added.is_empty() {
        s.push_str(&format!(
            "Added services ({}):\n",
            report.services_added.len()
        ));
        for r in &report.services_added {
            s.push_str(&format!("  - {}{}\n", r.service, contract(&r.contract)));
        }
        s.push('\n');
    }
    if !report.services_removed.is_empty() {
        s.push_str(&format!(
            "Removed services ({}):\n",
            report.services_removed.len()
        ));
        for r in &report.services_removed {
            s.push_str(&format!(
                "  - {}{}          [BREAKING]\n",
                r.service,
                contract(&r.contract)
            ));
        }
        s.push('\n');
    }
    if !report.services_changed.is_empty() {
        s.push_str(&format!(
            "Service changes ({}):\n",
            report.services_changed.len()
        ));
        for c in &report.services_changed {
            s.push_str(&format!("  {}\n", c.service));
            for ch in &c.changes {
                let flag = if ch.breaking {
                    "          [BREAKING]"
                } else {
                    ""
                };
                s.push_str(&format!("    - {}: {}{flag}\n", ch.path, ch.detail));
            }
        }
        s.push('\n');
    }

    let services_differ = !report.services_added.is_empty()
        || !report.services_removed.is_empty()
        || !report.services_changed.is_empty();
    if report.added.is_empty()
        && report.removed.is_empty()
        && report.changed.is_empty()
        && !services_differ
    {
        s.push_str("No differences.\n");
    } else if services_differ {
        s.push_str(&format!(
            "{} changed tool(s), {} changed service(s), {} marked BREAKING.\n",
            report.changed.len(),
            report.services_changed.len(),
            report.breaking_count
        ));
    } else {
        s.push_str(&format!(
            "{} changed tool(s), {} marked BREAKING.\n",
            report.changed.len(),
            report.breaking_count
        ));
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snap(descriptors: Vec<ToolDescriptor>) -> TypegenSnapshot {
        TypegenSnapshot {
            format_version: 1,
            captured_at: "2026-06-04T10:00:00Z".into(),
            source_query: Default::default(),
            descriptors,
            services: Vec::new(),
        }
    }

    fn service_snap(services: Vec<ServiceRecord>) -> TypegenSnapshot {
        TypegenSnapshot {
            services,
            ..snap(Vec::new())
        }
    }

    /// A service's contract change is reported without being called
    /// breaking; a removed response field and a changed codec are; a
    /// service no longer described is; and a diff with no service in it
    /// reads exactly as it did before services existed.
    #[test]
    fn described_services_are_diffed_by_name() {
        use super::super::service::tests::record;

        let old = record("summarize");
        let mut new = old.clone();
        new.contract = Some("3".into());
        new.output_schema = Some(r#"{"properties":{},"type":"object"}"#.into());
        let mut recoded = record("recoded");
        let was_json = recoded.clone();
        recoded.codec = Some("postcard".into());

        let report = diff(
            &service_snap(vec![old.clone(), was_json, record("gone")]),
            &service_snap(vec![new, recoded, record("arrived")]),
        );
        let names = |refs: &[ServiceRef]| -> Vec<String> {
            refs.iter().map(|r| r.service.clone()).collect()
        };
        assert_eq!(names(&report.services_added), ["arrived"]);
        assert_eq!(names(&report.services_removed), ["gone"]);

        let changed: std::collections::BTreeMap<&str, &ServiceChange> = report
            .services_changed
            .iter()
            .map(|c| (c.service.as_str(), c))
            .collect();
        let summarize = changed["summarize"];
        assert_eq!(summarize.from_contract.as_deref(), Some("2"));
        assert_eq!(summarize.to_contract.as_deref(), Some("3"));
        let contract = summarize
            .changes
            .iter()
            .find(|c| c.path == "contract")
            .expect("contract change");
        assert_eq!(contract.detail, "2 → 3");
        assert!(!contract.breaking);
        assert!(
            summarize
                .changes
                .iter()
                .any(|c| c.path == "output.summary" && c.breaking),
            "{:?}",
            summarize.changes
        );
        let codec = &changed["recoded"].changes;
        assert!(codec.iter().any(|c| c.path == "codec" && c.breaking));

        // One removed service, one removed response field, one codec.
        assert_eq!(report.breaking_count, 3);

        let text = render_text(&report);
        assert!(text.contains("Added services (1):"), "{text}");
        assert!(
            text.contains("  - gone contract 2          [BREAKING]"),
            "{text}"
        );
        assert!(text.contains("    - contract: 2 → 3\n"), "{text}");
        assert!(
            text.contains("0 changed tool(s), 2 changed service(s), 3 marked BREAKING."),
            "{text}"
        );

        // No service on either side: the report and its JSON are unchanged.
        let none = diff(&snap(Vec::new()), &snap(Vec::new()));
        assert_eq!(render_text(&none), "No differences.\n");
        let json = serde_json::to_string(&none).unwrap();
        assert!(!json.contains("services"), "{json}");
        // The same service on both sides is no difference either.
        let same = diff(&service_snap(vec![old.clone()]), &service_snap(vec![old]));
        assert_eq!(render_text(&same), "No differences.\n");
    }

    fn tool(id: &str, version: &str, input: Option<&str>, output: Option<&str>) -> ToolDescriptor {
        ToolDescriptor {
            tool_id: id.into(),
            name: id.into(),
            version: version.into(),
            description: None,
            input_schema: input.map(str::to_string),
            output_schema: output.map(str::to_string),
            requires: vec![],
            estimated_time_ms: 0,
            stateless: true,
            streaming: false,
            tags: vec![],
            pricing_terms: None,
            node_count: 1,
        }
    }

    #[test]
    fn detects_added_and_removed_tools() {
        let from = snap(vec![
            tool("a/keep", "1.0.0", None, None),
            tool("a/gone", "1.0.0", None, None),
        ]);
        let to = snap(vec![
            tool("a/keep", "1.0.0", None, None),
            tool("a/new", "1.0.0", None, None),
        ]);
        let r = diff(&from, &to);
        assert_eq!(r.added.len(), 1);
        assert_eq!(r.added[0].tool_id, "a/new");
        assert_eq!(r.removed.len(), 1);
        assert_eq!(r.removed[0].tool_id, "a/gone");
    }

    #[test]
    fn removed_tool_counts_as_breaking() {
        // TG-16: removing the only advertised tool leaves no surviving
        // change, so a count over `changed` alone stayed at zero and the
        // `--exit-code` gate passed although old callers lost the tool.
        let from = snap(vec![tool("a/gone", "1.0.0", None, None)]);
        let to = snap(vec![]);
        let r = diff(&from, &to);
        assert_eq!(r.removed.len(), 1);
        assert_eq!(r.breaking_count, 1, "{r:?}");
        assert!(
            render_text(&r).contains("a/gone v1.0.0          [BREAKING]"),
            "{}",
            render_text(&r)
        );
    }

    fn object(additional: &str) -> String {
        format!(
            r#"{{"type":"object","properties":{{"q":{{"type":"string"}}}},"additionalProperties":{additional}}}"#
        )
    }

    fn breaking(old: &str, new: &str, input: bool) -> u64 {
        let (old, new) = if input {
            (
                tool("t", "1", Some(old), None),
                tool("t", "1", Some(new), None),
            )
        } else {
            (
                tool("t", "1", None, Some(old)),
                tool("t", "1", None, Some(new)),
            )
        };
        diff(&snap(vec![old]), &snap(vec![new])).breaking_count
    }

    #[test]
    fn additional_properties_admission_and_type_changes_are_compared() {
        // TG-17: the named fields are identical in every pair, so before the
        // fix none of these produced any change at all.
        let open = object("true");
        let closed = object("false");
        let string = object(r#"{"type":"string"}"#);
        let integer = object(r#"{"type":"integer"}"#);
        let absent = r#"{"type":"object","properties":{"q":{"type":"string"}}}"#;

        // Input: narrowing admission breaks callers sending extras.
        assert_eq!(breaking(&open, &closed, true), 1);
        assert_eq!(breaking(absent, &closed, true), 1);
        assert_eq!(breaking(&open, &string, true), 1);
        assert_eq!(breaking(&string, &closed, true), 1);
        // A typed extra's value type changing breaks either side.
        assert_eq!(breaking(&string, &integer, true), 1);
        assert_eq!(breaking(&string, &integer, false), 1);
        // Input widening is listed, not breaking.
        assert_eq!(breaking(&closed, &open, true), 0);
        // Output: widening breaks consumers relying on the closed shape.
        assert_eq!(breaking(&closed, &open, false), 1);
        assert_eq!(breaking(&open, &closed, false), 0);

        let r = diff(
            &snap(vec![tool("t", "1", Some(&open), None)]),
            &snap(vec![tool("t", "1", Some(&closed), None)]),
        );
        assert!(
            r.changed[0]
                .changes
                .iter()
                .any(|c| c.path == "input" && c.detail == "additionalProperties true → false"),
            "{:?}",
            r.changed
        );
        // Absent and `true` admit the same keys: listed, not breaking.
        let r = diff(
            &snap(vec![tool("t", "1", Some(absent), None)]),
            &snap(vec![tool("t", "1", Some(&open), None)]),
        );
        assert_eq!(r.breaking_count, 0, "{:?}", r.changed);
    }

    #[test]
    fn flags_required_field_added_and_optional_to_required() {
        let old = r#"{"type":"object","properties":{"q":{"type":"string"}},"required":["q"]}"#;
        // `filter` added as required; existing `q` unchanged.
        let new = r#"{"type":"object","properties":{"q":{"type":"string"},"filter":{"type":"string"}},"required":["q","filter"]}"#;
        let r = diff(
            &snap(vec![tool("t", "1.0.0", Some(old), None)]),
            &snap(vec![tool("t", "1.1.0", Some(new), None)]),
        );
        assert_eq!(r.changed.len(), 1);
        let breaking: Vec<_> = r.changed[0].changes.iter().filter(|c| c.breaking).collect();
        assert!(
            breaking.iter().any(|c| c.path == "input.filter"),
            "{:?}",
            r.changed[0].changes
        );
        assert_eq!(r.breaking_count, 1);
    }

    #[test]
    fn flags_type_change_and_enum_narrowing() {
        let old = r#"{"type":"object","properties":{"score":{"type":"number"},"mode":{"enum":["a","b","c"]}}}"#;
        let new = r#"{"type":"object","properties":{"score":{"type":"integer"},"mode":{"enum":["a","b"]}}}"#;
        let r = diff(
            &snap(vec![tool("t", "1.0.0", None, Some(old))]),
            &snap(vec![tool("t", "2.0.0", None, Some(new))]),
        );
        let changes = &r.changed[0].changes;
        assert!(
            changes
                .iter()
                .any(|c| c.path == "output.score" && c.breaking),
            "{changes:?}"
        );
        assert!(
            changes
                .iter()
                .any(|c| c.path == "output.mode" && c.breaking && c.detail.contains("removed")),
            "{changes:?}"
        );
    }

    #[test]
    fn enum_widening_is_not_breaking() {
        let old = r#"{"type":"object","properties":{"mode":{"enum":["a"]}}}"#;
        let new = r#"{"type":"object","properties":{"mode":{"enum":["a","b"]}}}"#;
        let r = diff(
            &snap(vec![tool("t", "1.0.0", Some(old), None)]),
            &snap(vec![tool("t", "1.1.0", Some(new), None)]),
        );
        assert_eq!(r.breaking_count, 0, "{:?}", r.changed);
        assert!(r.changed[0]
            .changes
            .iter()
            .any(|c| c.detail.contains("added")));
    }

    #[test]
    fn enum_widening_does_not_hide_nullability_narrowing() {
        // TG-18: the added-member branch returned "not breaking" before the
        // nullability check ran, so dropping null went unflagged.
        let old =
            r#"{"type":"object","properties":{"mode":{"oneOf":[{"enum":["a"]},{"type":"null"}]}}}"#;
        let new = r#"{"type":"object","properties":{"mode":{"enum":["a","b"]}}}"#;
        let r = diff(
            &snap(vec![tool("t", "1.0.0", Some(old), None)]),
            &snap(vec![tool("t", "1.1.0", Some(new), None)]),
        );
        assert_eq!(r.breaking_count, 1, "{:?}", r.changed);
        let change = r.changed[0]
            .changes
            .iter()
            .find(|c| c.path == "input.mode")
            .expect("mode change");
        assert!(change.breaking, "{change:?}");
        assert!(
            change.detail.contains("added") && change.detail.contains("nullable → non-nullable"),
            "{change:?}"
        );
    }

    #[test]
    fn detects_breaking_change_inside_nested_object() {
        // `address` is a nested object; its `zip` goes optional → required.
        let old = r#"{"type":"object","properties":{"address":{"type":"object","properties":{"zip":{"type":"string"}}}}}"#;
        let new = r#"{"type":"object","properties":{"address":{"type":"object","properties":{"zip":{"type":"string"}},"required":["zip"]}}}"#;
        let r = diff(
            &snap(vec![tool("t", "1.0.0", Some(old), None)]),
            &snap(vec![tool("t", "1.1.0", Some(new), None)]),
        );
        assert_eq!(r.changed.len(), 1, "{:?}", r.changed);
        let changes = &r.changed[0].changes;
        assert!(
            changes
                .iter()
                .any(|c| c.path == "input.address.zip" && c.breaking),
            "expected nested breaking change, got {changes:?}"
        );
        assert_eq!(r.breaking_count, 1);
    }

    #[test]
    fn detects_breaking_change_inside_nullable_object() {
        // `address` is a *nullable* object (`object | null`); a required
        // sub-field added inside it must still surface as breaking.
        let old = r#"{"type":"object","properties":{"address":{"type":"object","nullable":true,"properties":{"zip":{"type":"string"}}}}}"#;
        let new = r#"{"type":"object","properties":{"address":{"type":"object","nullable":true,"properties":{"zip":{"type":"string"},"city":{"type":"string"}},"required":["city"]}}}"#;
        let r = diff(
            &snap(vec![tool("t", "1.0.0", Some(old), None)]),
            &snap(vec![tool("t", "1.1.0", Some(new), None)]),
        );
        assert_eq!(r.changed.len(), 1, "{:?}", r.changed);
        assert!(
            r.changed[0]
                .changes
                .iter()
                .any(|c| c.path == "input.address.city" && c.breaking),
            "expected nested breaking change in nullable object, got {:?}",
            r.changed[0].changes
        );
    }

    #[test]
    fn union_member_reordering_is_not_a_change() {
        // Same union, different member order — must not diff as a type change.
        let old = r#"{"type":"object","properties":{"v":{"oneOf":[{"type":"string"},{"type":"integer"}]}}}"#;
        let new = r#"{"type":"object","properties":{"v":{"oneOf":[{"type":"integer"},{"type":"string"}]}}}"#;
        let r = diff(
            &snap(vec![tool("t", "1.0.0", Some(old), None)]),
            &snap(vec![tool("t", "1.0.0", Some(new), None)]),
        );
        assert!(
            r.changed.is_empty(),
            "reordered union diffed: {:?}",
            r.changed
        );
    }

    #[test]
    fn refs_generation_refuses_still_diff_structurally() {
        // A snapshot whose schema carries a ref into a definition's
        // subschema, a dangling ref, a malformed pointer escape, or a `$ref`
        // beside a `type` that does not parse, parsed before refs were
        // checked. If `diff` refuses it, any edit to the schema text (here
        // its description, then its key order) falls back to the coarse
        // "schema changed" and is reported BREAKING.
        let old = r##"{"description":"v1","type":"object","properties":{
            "x":{"$ref":"#/$defs/A/properties/x"},
            "y":{"$ref":"#/$defs/Missing"},
            "z":{"$ref":"#/$defs/a~2b"},
            "w":{"$ref":"#/$defs/A","type":"date"}
        },"$defs":{"A":{"type":"object","properties":{"x":{"type":"string"}}}}}"##;
        let described = old.replace(r#""description":"v1""#, r#""description":"v2""#);
        let reordered = r##"{"$defs":{"A":{"properties":{"x":{"type":"string"}},"type":"object"}},
            "properties":{"w":{"type":"date","$ref":"#/$defs/A"},"z":{"$ref":"#/$defs/a~2b"},
            "y":{"$ref":"#/$defs/Missing"},"x":{"$ref":"#/$defs/A/properties/x"}},
            "type":"object","description":"v1"}"##;
        for (new, label) in [
            (described.as_str(), "description"),
            (reordered, "key order"),
        ] {
            for input in [true, false] {
                let (o, n) = if input {
                    (
                        tool("t", "1", Some(old), None),
                        tool("t", "1", Some(new), None),
                    )
                } else {
                    (
                        tool("t", "1", None, Some(old)),
                        tool("t", "1", None, Some(new)),
                    )
                };
                let r = diff(&snap(vec![o]), &snap(vec![n]));
                assert_eq!(r.breaking_count, 0, "{label} edit (input={input}): {r:?}");
                assert!(r.changed.is_empty(), "{label} edit (input={input}): {r:?}");
            }
        }
        // A real change behind such a ref is still compared.
        let narrowed = old.replace(r##""#/$defs/Missing"}"##, r##""#/$defs/Other"}"##);
        let r = diff(
            &snap(vec![tool("t", "1", None, Some(old))]),
            &snap(vec![tool("t", "1", None, Some(&narrowed))]),
        );
        assert_eq!(r.breaking_count, 1, "{r:?}");
        assert!(
            render_text(&r).contains("ref:Missing → ref:Other"),
            "{}",
            render_text(&r)
        );
        // Generation still refuses each of them.
        for bad in [
            r##"{"$ref":"#/$defs/A/properties/x","$defs":{"A":{}}}"##,
            r##"{"$ref":"#/$defs/Missing"}"##,
            r##"{"$ref":"#/$defs/a~2b","$defs":{"a~2b":{}}}"##,
            r##"{"$ref":"#/$defs/A","type":"date","$defs":{"A":{}}}"##,
        ] {
            assert!(schema::parse(bad).is_err(), "{bad}");
            assert!(schema::parse_for_diff(bad).is_ok(), "{bad}");
        }
    }

    #[test]
    fn identical_snapshots_have_no_diff() {
        let t = vec![tool(
            "t",
            "1.0.0",
            Some(r#"{"type":"object","properties":{"q":{"type":"string"}}}"#),
            None,
        )];
        let r = diff(&snap(t.clone()), &snap(t));
        assert!(r.added.is_empty() && r.removed.is_empty() && r.changed.is_empty());
        assert!(render_text(&r).contains("No differences"));
    }
}
