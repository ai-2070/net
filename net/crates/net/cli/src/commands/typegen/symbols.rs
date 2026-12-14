//! Generated symbol names for a tool's `$defs`.
//!
//! A tool carries two independent schemas, input and output, and each may
//! define its own `$defs`. A `$ref` resolves within the schema it appears
//! in, so the same definition name can mean two different types. Each
//! definition is therefore named per *slot*:
//!
//! - a name defined in one slot only, or defined identically in both (and
//!   every definition it reaches is too), gets `{Prefix}{Name}` and is
//!   declared once;
//! - a name both slots define differently gets `{Prefix}Input{Name}` and
//!   `{Prefix}Output{Name}`, and each slot's `$ref`s resolve to its own.
//!
//! Every symbol is then allocated from a [`Namespace`] holding the names
//! already in use (the generated request / response / helper names, the
//! renderer's imports, other definitions, and for TypeScript every other
//! tool's exports): distinct definitions whose names sanitize alike
//! (`foo-bar` and `foo_bar`), or a definition named `Request`, get the
//! next free `Name2`, `Name3`, … instead of rebinding a name.

use std::collections::{BTreeMap, BTreeSet};

use super::pascal_case;
use super::schema::{Additional, ParsedSchema, Schema};

/// Which of a tool's two schemas a definition or reference belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Slot {
    Input,
    Output,
}

/// The generated symbol of every `$def`, per slot.
#[derive(Debug, Default)]
pub(super) struct DefSymbols {
    prefix: String,
    input: BTreeMap<String, String>,
    output: BTreeMap<String, String>,
    /// Output definitions declared once, under the input's symbol.
    shared: BTreeSet<String>,
}

impl DefSymbols {
    /// Name every definition of `input` and `output` for a tool whose
    /// symbols start with `prefix`.
    pub(super) fn new(
        prefix: &str,
        input: &ParsedSchema,
        output: Option<&ParsedSchema>,
        ns: &mut Namespace,
    ) -> Self {
        let in_defs: BTreeMap<&str, &Schema> =
            input.defs.iter().map(|(n, s)| (n.as_str(), s)).collect();
        let out_defs: BTreeMap<&str, &Schema> = output
            .map(|o| o.defs.iter().map(|(n, s)| (n.as_str(), s)).collect())
            .unwrap_or_default();
        let shared = shared_defs(&in_defs, &out_defs);

        let mut symbols = DefSymbols {
            prefix: prefix.to_string(),
            ..Default::default()
        };
        // Source order (input, then output), so allocation is stable.
        let no_defs = Vec::new();
        let out_list = output.map_or(&no_defs, |o| &o.defs);
        for (slot, defs, other, qualifier) in [
            (Slot::Input, &input.defs, &out_defs, "Input"),
            (Slot::Output, out_list, &in_defs, "Output"),
        ] {
            for (name, _) in defs {
                let symbol = if slot == Slot::Output && shared.contains(name.as_str()) {
                    symbols.input[name].clone()
                } else if other.contains_key(name.as_str()) && !shared.contains(name.as_str()) {
                    ns.alloc(&format!("{prefix}{qualifier}{}", pascal_case(name)))
                } else {
                    ns.alloc(&format!("{prefix}{}", pascal_case(name)))
                };
                let map = match slot {
                    Slot::Input => &mut symbols.input,
                    Slot::Output => &mut symbols.output,
                };
                map.insert(name.clone(), symbol);
            }
        }
        symbols.shared = shared.into_iter().map(str::to_string).collect();
        symbols
    }

    /// No definitions; every `$ref` takes the `{Prefix}{Name}` fallback.
    #[cfg(test)]
    pub(super) fn empty(prefix: &str) -> Self {
        DefSymbols {
            prefix: prefix.to_string(),
            ..Default::default()
        }
    }

    /// The symbol a `$ref` to `name` in `slot` resolves to. A name outside
    /// the map (only reachable from a hand-built fragment: parsing refuses
    /// dangling refs) falls back to `{Prefix}{Name}`.
    pub(super) fn get(&self, slot: Slot, name: &str) -> String {
        let map = match slot {
            Slot::Input => &self.input,
            Slot::Output => &self.output,
        };
        map.get(name)
            .cloned()
            .unwrap_or_else(|| format!("{}{}", self.prefix, pascal_case(name)))
    }

    /// Whether the output definition `name` is declared once with the
    /// input's, so the output slot must not declare it again.
    pub(super) fn is_shared(&self, name: &str) -> bool {
        self.shared.contains(name)
    }
}

/// The names already bound in one generated scope (a Python module, or the
/// TypeScript barrel every module is re-exported through).
#[derive(Debug, Default)]
pub(super) struct Namespace {
    taken: BTreeSet<String>,
}

impl Namespace {
    /// Claim `name` exactly; `false` if it is already bound.
    pub(super) fn reserve(&mut self, name: &str) -> bool {
        self.taken.insert(name.to_string())
    }

    /// Claim `wanted`, or the first free `wanted2`, `wanted3`, ….
    pub(super) fn alloc(&mut self, wanted: &str) -> String {
        if self.reserve(wanted) {
            return wanted.to_string();
        }
        (2u32..)
            .map(|n| format!("{wanted}{n}"))
            .find(|candidate| self.reserve(candidate))
            .unwrap_or_else(|| wanted.to_string())
    }
}

/// Names both slots define identically, where every definition the
/// schema reaches through `$ref` is itself shared: an identical schema
/// whose refs mean different types in each slot is not the same type.
fn shared_defs<'a>(
    input: &BTreeMap<&'a str, &Schema>,
    output: &BTreeMap<&'a str, &Schema>,
) -> BTreeSet<&'a str> {
    let mut shared: BTreeSet<&str> = input
        .iter()
        .filter(|(name, schema)| output.get(*name) == Some(*schema))
        .map(|(name, _)| *name)
        .collect();
    loop {
        let before = shared.len();
        let keep: BTreeSet<&str> = shared
            .iter()
            .copied()
            .filter(|name| {
                let mut refs = Vec::new();
                collect_refs(input[name], &mut refs);
                refs.iter().all(|r| shared.contains(r.as_str()))
            })
            .collect();
        shared = keep;
        if shared.len() == before {
            return shared;
        }
    }
}

fn collect_refs(schema: &Schema, out: &mut Vec<String>) {
    match schema {
        Schema::Ref(name) => out.push(name.clone()),
        Schema::Array(inner) => collect_refs(inner, out),
        Schema::Tuple(items) | Schema::Union(items) | Schema::Intersection(items) => {
            items.iter().for_each(|s| collect_refs(s, out))
        }
        Schema::Object(obj) => {
            obj.properties
                .iter()
                .for_each(|(_, s)| collect_refs(s, out));
            if let Additional::Typed(t) = &obj.additional {
                collect_refs(t, out);
            }
        }
        Schema::Primitive(_) | Schema::Enum(_) | Schema::Const(_) | Schema::Unknown => {}
    }
}

#[cfg(test)]
mod tests {
    use super::super::schema;
    use super::*;

    fn symbols(input: &str, output: &str) -> DefSymbols {
        let i = schema::parse(input).expect("input");
        let o = schema::parse(output).expect("output");
        DefSymbols::new("T", &i, Some(&o), &mut Namespace::default())
    }

    #[test]
    fn definitions_never_rebind_a_taken_name() {
        // TG-03: `foo-bar` and `foo_bar` both sanitized to `TFooBar`, and a
        // definition named `Request` became the generated request type.
        let mut ns = Namespace::default();
        assert!(ns.reserve("TRequest"));
        let i = schema::parse(
            r#"{"$defs":{"foo-bar":{"type":"string"},"foo_bar":{"type":"integer"},"Request":{}}}"#,
        )
        .expect("input");
        let s = DefSymbols::new("T", &i, None, &mut ns);
        assert_eq!(s.get(Slot::Input, "foo-bar"), "TFooBar");
        assert_eq!(s.get(Slot::Input, "foo_bar"), "TFooBar2");
        assert_eq!(s.get(Slot::Input, "Request"), "TRequest2");
        assert_eq!(ns.alloc("TFooBar"), "TFooBar3");
    }

    #[test]
    fn conflicting_definitions_get_slot_qualified_symbols() {
        let s = symbols(
            r#"{"$defs":{"Payload":{"type":"string"},"Only":{"type":"string"}}}"#,
            r#"{"$defs":{"Payload":{"type":"integer"}}}"#,
        );
        assert_eq!(s.get(Slot::Input, "Payload"), "TInputPayload");
        assert_eq!(s.get(Slot::Output, "Payload"), "TOutputPayload");
        assert_eq!(s.get(Slot::Input, "Only"), "TOnly");
        assert!(!s.is_shared("Payload"));
    }

    #[test]
    fn identical_definitions_are_shared_unless_their_refs_differ() {
        // `Mode` is identical in both slots: declared once. `Wrap` is
        // textually identical but refers to `Item`, which differs.
        let s = symbols(
            r##"{"$defs":{"Mode":{"enum":["a"]},"Wrap":{"$ref":"#/$defs/Item"},"Item":{"type":"string"}}}"##,
            r##"{"$defs":{"Mode":{"enum":["a"]},"Wrap":{"$ref":"#/$defs/Item"},"Item":{"type":"integer"}}}"##,
        );
        assert!(s.is_shared("Mode"));
        assert_eq!(s.get(Slot::Output, "Mode"), "TMode");
        assert!(!s.is_shared("Wrap"));
        assert_eq!(s.get(Slot::Input, "Wrap"), "TInputWrap");
        assert_eq!(s.get(Slot::Output, "Wrap"), "TOutputWrap");
    }
}
