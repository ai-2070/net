//! E-2 — downstream type-check of generated TypeScript. Generates modules
//! from a fixture snapshot, writes a `tsc`-strict consumer project that
//! imports them, and runs `tsc --noEmit`. If `tsc` can't be found the test
//! skips (CI installs TypeScript to exercise the check).

use std::process::Command;

use assert_cmd::Command as AssertCommand;
use serde_json::json;
use tempfile::TempDir;

fn snapshot_json() -> Vec<u8> {
    // `additionalProperties` is typed (string) while a named prop is a number:
    // the generated index signature must widen to cover the named-prop types,
    // or `tsc --strict` rejects the object. Exercises the widening fix.
    let input = r#"{"type":"object","properties":{"query":{"type":"string"},"max_results":{"type":"integer"}},"required":["query"],"additionalProperties":{"type":"string"}}"#;
    let output = r##"{"type":"object","properties":{"results":{"type":"array","items":{"$ref":"#/$defs/Result"}}},"$defs":{"Result":{"type":"object","properties":{"url":{"type":"string"},"title":{"type":"string"}},"required":["url","title"]}}}"##;
    let snapshot = json!({
        "format_version": 1,
        "captured_at": "2026-06-04T10:00:00Z",
        "source_query": { "tags": [], "tools": [] },
        "descriptors": [{
            "tool_id": "acme/web_search", "name": "Web Search", "version": "1.2.0",
            "description": "Search the web for query terms",
            "input_schema": input, "output_schema": output,
            "requires": [], "estimated_time_ms": 800, "stateless": true,
            "streaming": false, "tags": ["search"], "node_count": 1
        }]
    });
    serde_json::to_vec_pretty(&snapshot).expect("serialize snapshot")
}

/// Discover a working `tsc`: `$TYPEGEN_TSC`, then `tsc` / `tsc.cmd`, then
/// `npx --no-install tsc` (and the Windows `.cmd` variants). Returns the
/// `(program, leading_args)` whose `--version` probe succeeds.
fn find_tsc() -> Option<(String, Vec<String>)> {
    let mut candidates: Vec<(String, Vec<String>)> = Vec::new();
    if let Ok(custom) = std::env::var("TYPEGEN_TSC") {
        candidates.push((custom, vec![]));
    }
    candidates.push(("tsc".into(), vec![]));
    candidates.push(("tsc.cmd".into(), vec![]));
    candidates.push(("npx".into(), vec!["--no-install".into(), "tsc".into()]));
    candidates.push(("npx.cmd".into(), vec!["--no-install".into(), "tsc".into()]));

    for (program, args) in candidates {
        let Ok(out) = Command::new(&program).args(&args).arg("--version").output() else {
            continue;
        };
        // The tsconfig uses `moduleResolution: bundler`, which needs TS ≥ 5.0;
        // an older `tsc` errors on the config rather than type-checking, so
        // treat it as absent (skip) instead of a spurious failure.
        if out.status.success()
            && tsc_major(&String::from_utf8_lossy(&out.stdout)).is_some_and(|m| m >= 5)
        {
            return Some((program, args));
        }
    }
    None
}

/// Major version from `tsc --version` output (`"Version 6.0.3"` → `6`).
fn tsc_major(version_output: &str) -> Option<u32> {
    version_output
        .split_whitespace()
        .last()?
        .split('.')
        .next()?
        .parse()
        .ok()
}

#[test]
fn generated_ts_typechecks_under_tsc_strict() {
    let Some((tsc, tsc_args)) = find_tsc() else {
        eprintln!("skipping E-2: no tsc found (set TYPEGEN_TSC or install typescript)");
        return;
    };

    let home = TempDir::new().expect("home");
    let work = TempDir::new().expect("work");
    let snap = work.path().join("tools.snapshot");
    let out = work.path().join("generated");
    std::fs::write(&snap, snapshot_json()).expect("write snapshot");

    let mut gen = AssertCommand::cargo_bin("net-mesh").expect("cargo_bin");
    gen.env("HOME", home.path())
        .env("XDG_CONFIG_HOME", home.path())
        .env("USERPROFILE", home.path());
    let status = gen
        .args([
            "typegen",
            "generate",
            "--language",
            "ts",
            "--from-snapshot",
            snap.to_str().expect("snap"),
            "--out",
            out.to_str().expect("out"),
        ])
        .output()
        .expect("invoke net-mesh");
    assert!(
        status.status.success(),
        "generate failed: {}",
        String::from_utf8_lossy(&status.stderr)
    );

    // Strict tsconfig (`moduleResolution: bundler` needs TS ≥ 5.0; CI installs
    // a current TypeScript, so the check runs there).
    std::fs::write(
        work.path().join("tsconfig.json"),
        r#"{
  "compilerOptions": {
    "strict": true,
    "noEmit": true,
    "target": "es2020",
    "module": "esnext",
    "moduleResolution": "bundler",
    "lib": ["es2020"],
    "skipLibCheck": true,
    "types": []
  },
  "include": ["consumer.ts", "generated/**/*.ts"]
}
"#,
    )
    .expect("write tsconfig");

    // Consumer exercising request (required + optional), response, the
    // nested $def type, and the call helper.
    std::fs::write(
        work.path().join("consumer.ts"),
        r#"import { callAcmeWebSearch } from "./generated/index";
import type {
  AcmeWebSearchRequest,
  AcmeWebSearchResponse,
  AcmeWebSearchResult,
} from "./generated/index";

const req: AcmeWebSearchRequest = { query: "net mesh", max_results: 5 };

declare const mesh: { call: (tool: string, input: unknown) => Promise<unknown> };

export async function run(): Promise<AcmeWebSearchResponse> {
  const res = await callAcmeWebSearch(mesh, req);
  const first: AcmeWebSearchResult | undefined = res.results?.[0];
  void first;
  return res;
}
"#,
    )
    .expect("write consumer");

    let output = Command::new(&tsc)
        .args(&tsc_args)
        .args(["-p", "tsconfig.json"])
        .current_dir(work.path())
        .output()
        .expect("run tsc");
    assert!(
        output.status.success(),
        "tsc --strict rejected the generated TypeScript:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

// ── per-defect fixtures (bug audit TG-*) ────────────────────────────
//
// Each fixture generates modules from tool descriptors and runs `tsc
// --strict` over a consumer that assigns values the schema accepts and,
// under `@ts-expect-error`, values it rejects: a generated type that is too
// loose turns the directive into an "unused" error, one that is too strict
// rejects the valid assignment. Skips when no `tsc` ≥ 5 is found.

/// A snapshot descriptor for `tool_id` with the given input / output schema.
fn descriptor(tool_id: &str, input: &str, output: Option<&str>) -> serde_json::Value {
    json!({
        "tool_id": tool_id, "name": tool_id, "version": "1.0.0",
        "description": "fixture", "input_schema": input, "output_schema": output,
        "requires": [], "estimated_time_ms": 0, "stateless": true,
        "streaming": false, "tags": [], "node_count": 1
    })
}

/// Generate `descriptors` into `generated/` and type-check `consumer` (which
/// imports from `./generated/index`) under `tsc --strict`.
fn typecheck(descriptors: serde_json::Value, consumer: &str) {
    let Some((tsc, tsc_args)) = find_tsc() else {
        eprintln!("skipping: no tsc found (set TYPEGEN_TSC or install typescript)");
        return;
    };
    let home = TempDir::new().expect("home");
    let work = TempDir::new().expect("work");
    let snap = work.path().join("tools.snapshot");
    let snapshot = json!({
        "format_version": 1,
        "captured_at": "2026-06-04T10:00:00Z",
        "source_query": { "tags": [], "tools": [] },
        "descriptors": descriptors,
    });
    std::fs::write(&snap, serde_json::to_vec_pretty(&snapshot).expect("ser")).expect("snap");
    let out = work.path().join("generated");
    let generated = AssertCommand::cargo_bin("net-mesh")
        .expect("cargo_bin")
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", home.path())
        .env("USERPROFILE", home.path())
        .args([
            "typegen",
            "generate",
            "--language",
            "ts",
            "--from-snapshot",
            snap.to_str().expect("snap"),
            "--out",
            out.to_str().expect("out"),
        ])
        .output()
        .expect("invoke net-mesh");
    let stderr = String::from_utf8_lossy(&generated.stderr);
    assert!(generated.status.success(), "generate failed: {stderr}");
    assert!(
        !stderr.contains("skipped"),
        "a fixture tool was skipped: {stderr}"
    );
    std::fs::write(
        work.path().join("tsconfig.json"),
        r#"{
  "compilerOptions": {
    "strict": true,
    "noEmit": true,
    "target": "es2020",
    "module": "esnext",
    "moduleResolution": "bundler",
    "lib": ["es2020"],
    "skipLibCheck": true,
    "types": []
  },
  "include": ["consumer.ts", "generated/**/*.ts"]
}
"#,
    )
    .expect("write tsconfig");
    std::fs::write(work.path().join("consumer.ts"), consumer).expect("consumer");
    let output = Command::new(&tsc)
        .args(&tsc_args)
        .args(["-p", "tsconfig.json"])
        .current_dir(work.path())
        .output()
        .expect("run tsc");
    assert!(
        output.status.success(),
        "tsc --strict rejected the generated TypeScript:\nstdout:\n{}\nstderr:\n{}\nmodules:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
        dump_modules(&out)
    );
}

/// Every generated `.ts` file's contents, for a failure message.
fn dump_modules(out: &std::path::Path) -> String {
    let mut s = String::new();
    let mut stack = vec![out.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|e| e == "ts") {
                s.push_str(&format!(
                    "--- {}\n{}\n",
                    path.display(),
                    std::fs::read_to_string(&path).unwrap_or_default()
                ));
            }
        }
    }
    s
}

/// TG-01: an array of enum members and a union inside `allOf` keep their
/// precedence. Before the fix `tags` rendered `"a" | "b"[]` (rejecting
/// `["a"]`, accepting `"a"`) and `pick` rendered `Base & A | B` (accepting
/// a bare `B` without the intersected `Base`).
#[test]
fn compound_element_and_operand_types_keep_precedence() {
    let input = r##"{"type":"object","properties":{
        "tags":{"type":"array","items":{"enum":["a","b"]}},
        "pick":{"allOf":[{"$ref":"#/$defs/Base"},{"oneOf":[{"$ref":"#/$defs/A"},{"$ref":"#/$defs/B"}]}]}
    },"required":["tags","pick"],"$defs":{
        "Base":{"type":"object","properties":{"id":{"type":"string"}},"required":["id"]},
        "A":{"type":"object","properties":{"a":{"type":"number"}},"required":["a"]},
        "B":{"type":"object","properties":{"b":{"type":"number"}},"required":["b"]}
    }}"##;
    typecheck(
        json!([descriptor("tg/one", input, None)]),
        r#"import type { TgOneRequest } from "./generated/index";

export const ok: TgOneRequest = { tags: ["a", "b"], pick: { id: "x", a: 1 } };
// @ts-expect-error a scalar member is not an array of members
export const scalar: TgOneRequest = { tags: "a", pick: { id: "x", a: 1 } };
// @ts-expect-error a union member alone lacks the intersected Base
export const noBase: TgOneRequest = { tags: [], pick: { b: 1 } };
"#,
    );
}

/// TG-13: escaped JSON Pointer refs resolve to the generated definitions.
/// Before the fix the ref rendered `TgThirteenA1b`, which no declaration
/// defines.
#[test]
fn escaped_json_pointer_refs_resolve() {
    let input = r##"{"type":"object","properties":{
        "x":{"$ref":"#/$defs/a~1b"},"y":{"$ref":"#/$defs/c~0d"}
    },"required":["x","y"],"$defs":{
        "a/b":{"type":"object","properties":{"v":{"type":"string"}},"required":["v"]},
        "c~d":{"type":"array","items":{"type":"integer"}}
    }}"##;
    typecheck(
        json!([descriptor("tg/thirteen", input, None)]),
        r#"import type { TgThirteenRequest } from "./generated/index";

export const ok: TgThirteenRequest = { x: { v: "s" }, y: [1, 2] };
// @ts-expect-error `y` is an array of integers
export const bad: TgThirteenRequest = { x: { v: "s" }, y: "no" };
"#,
    );
}

/// TG-02: input and output schemas each define `Payload` differently and
/// share an identical enum `Mode`. Before the fix both slots declared
/// `TgTwoPayload` and `TgTwoMode` in one module, which tsc rejects as
/// conflicting declarations.
#[test]
fn input_and_output_definitions_resolve_in_their_own_slot() {
    let input = r##"{"type":"object","properties":{"p":{"$ref":"#/$defs/Payload"},"m":{"$ref":"#/$defs/Mode"}},
        "required":["p","m"],"$defs":{"Payload":{"type":"object","properties":{"s":{"type":"string"}},"required":["s"]},"Mode":{"enum":["a","b"]}}}"##;
    let output = r##"{"type":"object","properties":{"p":{"$ref":"#/$defs/Payload"},"m":{"$ref":"#/$defs/Mode"}},
        "required":["p","m"],"$defs":{"Payload":{"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]},"Mode":{"enum":["a","b"]}}}"##;
    typecheck(
        json!([descriptor("tg/two", input, Some(output))]),
        r#"import type { TgTwoRequest, TgTwoResponse, TgTwoMode } from "./generated/index";

export const req: TgTwoRequest = { p: { s: "x" }, m: "a" };
export const resp: TgTwoResponse = { p: { n: 1 }, m: "b" };
export const mode: TgTwoMode = "a";
// @ts-expect-error the request's Payload is the input's
export const wrong: TgTwoRequest = { p: { n: 1 }, m: "a" };
"#,
    );
}

/// TG-03: generated symbols never rebind one another. Within a tool,
/// definitions `foo-bar` and `foo_bar` both sanitize to `FooBar`, and a
/// definition named `Request` is the generated request's name; across
/// tools, `acme`'s definition `WebSearchRequest` is `acme/web_search`'s
/// request name in the shared `index.ts` barrel. Before the fix each pair
/// was declared twice (or exported twice), which tsc rejects.
#[test]
fn colliding_generated_symbols_are_allocated_distinct_names() {
    let first = r##"{"type":"object","properties":{
        "a":{"$ref":"#/$defs/foo-bar"},"b":{"$ref":"#/$defs/foo_bar"},"c":{"$ref":"#/$defs/Request"}
    },"required":["a","b","c"],"$defs":{
        "foo-bar":{"type":"string"},"foo_bar":{"type":"integer"},
        "Request":{"type":"object","properties":{"r":{"type":"boolean"}},"required":["r"]}
    }}"##;
    let second = r##"{"type":"object","properties":{"w":{"$ref":"#/$defs/WebSearchRequest"}},
        "required":["w"],"$defs":{"WebSearchRequest":{"type":"string"}}}"##;
    let third = r#"{"type":"object","properties":{"q":{"type":"number"}},"required":["q"]}"#;
    typecheck(
        json!([
            descriptor("tg/three", first, None),
            descriptor("acme", second, None),
            descriptor("acme/web_search", third, None),
        ]),
        r#"import type { TgThreeRequest, AcmeRequest, AcmeWebSearchRequest } from "./generated/index";

export const three: TgThreeRequest = { a: "s", b: 1, c: { r: true } };
export const acme: AcmeRequest = { w: "s" };
export const search: AcmeWebSearchRequest = { q: 1 };
// @ts-expect-error `b` is the integer definition, not the string one
export const wrong: TgThreeRequest = { a: "s", b: "s", c: { r: true } };
"#,
    );
}

/// TG-14: an object's own `required` property beside an `allOf` is kept.
/// Before the fix the request type was only the `allOf` (`TgFourteenB`),
/// so omitting the required `a` type-checked.
#[test]
fn composition_keeps_sibling_constraints() {
    let input = r##"{"type":"object","properties":{"a":{"type":"string"}},"required":["a"],
        "allOf":[{"$ref":"#/$defs/B"}],
        "$defs":{"B":{"type":"object","properties":{"b":{"type":"string"}},"required":["b"]}}}"##;
    typecheck(
        json!([descriptor("tg/fourteen", input, None)]),
        r#"import type { TgFourteenRequest } from "./generated/index";

export const ok: TgFourteenRequest = { a: "x", b: "y" };
// @ts-expect-error the sibling `required: ["a"]` applies
export const noA: TgFourteenRequest = { b: "y" };
// @ts-expect-error the `allOf` member's `required: ["b"]` applies
export const noB: TgFourteenRequest = { a: "x" };
"#,
    );
}

/// TG-14 review: the same two shapes in TypeScript — a `type` beside a
/// `$ref` renders `string & Mode`, and `properties` beside a `oneOf`
/// renders the object intersected with the union. Both keep every
/// constraint under `tsc --strict`.
#[test]
fn primitive_and_union_siblings_keep_their_types() {
    let input = r##"{"type":"object","properties":{"mode":{"type":"string","$ref":"#/$defs/Mode"}},
        "required":["mode"],"$defs":{"Mode":{"enum":["a","b"]}}}"##;
    let output = r##"{"type":"object","properties":{"kind":{"enum":["cat","dog"]}},"required":["kind"],
        "oneOf":[{"$ref":"#/$defs/Cat"},{"$ref":"#/$defs/Dog"}],
        "$defs":{"Cat":{"type":"object","properties":{"purrs":{"type":"boolean"}},"required":["purrs"]},
                 "Dog":{"type":"object","properties":{"barks":{"type":"boolean"}},"required":["barks"]}}}"##;
    typecheck(
        json!([descriptor("tg/narrow", input, Some(output))]),
        r#"import type { TgNarrowRequest, TgNarrowResponse } from "./generated/index";

export const ok: TgNarrowRequest = { mode: "a" };
// @ts-expect-error `mode` is the referenced enum
export const badMode: TgNarrowRequest = { mode: "c" };
export const cat: TgNarrowResponse = { kind: "cat", purrs: true };
export const dog: TgNarrowResponse = { kind: "dog", barks: false };
// @ts-expect-error the sibling `required: ["kind"]` applies
export const noKind: TgNarrowResponse = { purrs: true };
// @ts-expect-error one of the `oneOf` members applies
export const neither: TgNarrowResponse = { kind: "cat" };
"#,
    );
}

/// TG-14 review: a sibling `required` naming a property only the `$ref`
/// member declares rendered `Record<string, unknown> & B`, so the
/// inherited optional `b` stayed optional and `{}` type-checked.
#[test]
fn all_of_keeps_inherited_required() {
    let input = r##"{"allOf":[{"$ref":"#/$defs/B"},
            {"type":"object","properties":{"n":{"type":"integer"}}},
            {"type":"object","properties":{"n":{"enum":[1,2]}}}],
        "required":["b"],
        "$defs":{"B":{"type":"object","properties":{"b":{"type":"string"}}}}}"##;
    typecheck(
        json!([descriptor("tg/inherit", input, None)]),
        r#"import type { TgInheritRequest } from "./generated/index";

export const ok: TgInheritRequest = { b: "x", n: 2 };
// @ts-expect-error the sibling `required: ["b"]` applies to the inherited `b`
export const noB: TgInheritRequest = {};
// @ts-expect-error `b` keeps the base's type
export const wrongB: TgInheritRequest = { b: 1 };
// @ts-expect-error both members' constraints on `n` apply
export const wrongN: TgInheritRequest = { b: "x", n: 3 };
"#,
    );
}

/// TG-14 review: `oneOf` branches with only `required` require their key,
/// and keep other keys open.
#[test]
fn objects_declaring_no_properties_are_open() {
    let input = r#"{"type":"object","properties":{
        "src":{"oneOf":[{"required":["url"]},{"required":["path"]}]}
    },"required":["src"]}"#;
    typecheck(
        json!([descriptor("tg/open", input, Some(r#"{"type":"object"}"#))]),
        r#"import type { TgOpenRequest, TgOpenResponse } from "./generated/index";

export const url: TgOpenRequest = { src: { url: "u" } };
export const path: TgOpenRequest = { src: { path: "p", mode: 1 } };
// @ts-expect-error one of the branches' required keys must be present
export const neither: TgOpenRequest = { src: { other: 1 } };
export const reply: TgOpenResponse = { id: 7, tags: ["a"] };
"#,
    );
}
