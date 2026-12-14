//! E-3 — downstream type-check of generated Python. Generates a Pydantic
//! package from a fixture snapshot, writes a consumer that imports the
//! models + call helper, and verifies:
//!
//! 1. every generated `.py` / `.pyi` parses (always, when Python is present);
//! 2. `mypy --strict` (with the Pydantic plugin) accepts the consumer, when
//!    mypy + pydantic are available.
//!
//! Skips cleanly when a toolchain is absent so the suite still passes where
//! Python / mypy aren't installed; CI installs them to exercise the check.

use std::path::{Path, PathBuf};
use std::process::Command;

use assert_cmd::Command as AssertCommand;
use serde_json::json;
use tempfile::TempDir;

fn snapshot_json() -> Vec<u8> {
    // `sort-order` is a non-identifier property → sanitized attr `sort_order`
    // + `Field(alias="sort-order")`; exercises the populate_by_name path.
    let input = r#"{"type":"object","properties":{"query":{"type":"string"},"max_results":{"type":"integer"},"sort-order":{"type":"string"}},"required":["query"]}"#;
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

/// First working Python interpreter (`python`, `python3`, then the Windows
/// `py` launcher), or `None`.
fn python() -> Option<String> {
    for cand in ["python", "python3", "py"] {
        let ok = Command::new(cand)
            .arg("--version")
            .output()
            .map(|o| o.status.success())
            .unwrap_or(false);
        if ok {
            return Some(cand.to_string());
        }
    }
    None
}

fn tool_available(py: &str, args: &[&str]) -> bool {
    Command::new(py)
        .args(args)
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

/// Every generated `.py` / `.pyi` under `root`.
fn python_files(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if matches!(
                path.extension().and_then(|e| e.to_str()),
                Some("py") | Some("pyi")
            ) {
                out.push(path);
            }
        }
    }
    out
}

#[test]
fn generated_python_compiles_and_typechecks() {
    let Some(py) = python() else {
        eprintln!("skipping E-3: no python interpreter found");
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
            "python",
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

    // Consumer that exercises the request constructor + response access.
    std::fs::write(
        work.path().join("consumer.py"),
        "from generated.acme_web_search import (\n\
        \x20   AcmeWebSearchRequest,\n\
        \x20   AcmeWebSearchResponse,\n\
        \x20   call_acme_web_search,\n\
        )\n\
        \n\
        \n\
        def build() -> AcmeWebSearchRequest:\n\
        \x20   # Omits the optional max_results / sort-order: optional fields\n\
        \x20   # must be omittable under mypy --strict (the .pyi default fix).\n\
        \x20   return AcmeWebSearchRequest(query=\"net mesh\")\n\
        \n\
        \n\
        def count(res: AcmeWebSearchResponse) -> int:\n\
        \x20   return len(res.results or [])\n\
        \n\
        \n\
        __all__ = [\"build\", \"count\", \"call_acme_web_search\"]\n",
    )
    .expect("write consumer");

    // (1) Syntax gate — always runs when Python is present.
    let files = python_files(&out);
    assert!(!files.is_empty(), "no generated python files found");
    let mut args = vec![
        "-c".to_string(),
        "import ast, sys\nfor f in sys.argv[1:]:\n    ast.parse(open(f, encoding='utf-8').read(), f)\n".to_string(),
    ];
    args.extend(files.iter().map(|f| f.display().to_string()));
    let parse = Command::new(&py)
        .args(&args)
        .output()
        .expect("run python ast parse");
    assert!(
        parse.status.success(),
        "generated python failed to parse:\n{}",
        String::from_utf8_lossy(&parse.stderr)
    );

    let have_mypy = tool_available(&py, &["-m", "mypy", "--version"]);
    let have_pydantic = tool_available(&py, &["-c", "import pydantic"]);

    // (2) Runtime gate — construct the model by the *safe attr name* of an
    // aliased field and round-trip through `model_dump(by_alias=True)`. This
    // only works when `populate_by_name=True` is emitted; without it Pydantic
    // rejects construction by attr name, so this is the regression guard.
    if have_pydantic {
        let probe = Command::new(&py)
            .args([
                "-c",
                "from generated.acme_web_search import AcmeWebSearchRequest\n\
                 r = AcmeWebSearchRequest(query='q', sort_order='asc')\n\
                 d = r.model_dump(exclude_none=True, by_alias=True)\n\
                 assert d['sort-order'] == 'asc', d\n\
                 assert d['query'] == 'q', d\n",
            ])
            .current_dir(work.path())
            .output()
            .expect("run pydantic runtime probe");
        assert!(
            probe.status.success(),
            "pydantic rejected construction by attr name (populate_by_name missing?):\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&probe.stdout),
            String::from_utf8_lossy(&probe.stderr)
        );
    }

    // (3) mypy --strict — only when mypy + pydantic are available.
    if !have_mypy || !have_pydantic {
        eprintln!(
            "skipping E-3 mypy portion (mypy={have_mypy}, pydantic={have_pydantic}); syntax gate passed"
        );
        return;
    }

    std::fs::write(
        work.path().join("mypy.ini"),
        "[mypy]\nstrict = True\nplugins = pydantic.mypy\n",
    )
    .expect("write mypy.ini");

    let mypy = Command::new(&py)
        .args(["-m", "mypy", "--config-file", "mypy.ini", "consumer.py"])
        .current_dir(work.path())
        .output()
        .expect("run mypy");
    assert!(
        mypy.status.success(),
        "mypy --strict rejected the generated python:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&mypy.stdout),
        String::from_utf8_lossy(&mypy.stderr)
    );
}

// ── per-defect fixtures (bug audit TG-*) ────────────────────────────
//
// Each fixture generates a package from one or more tool descriptors and
// runs a probe under the real interpreter: the package imports (so every
// generated module executes, not only parses), and the probe round-trips a
// value through the generated models and call helper. Like the E-3 check
// above, they skip when Python + Pydantic v2 are absent; CI's `cli-tests`
// job installs both.

/// A snapshot descriptor for `tool_id` with the given input / output schema.
fn descriptor(tool_id: &str, input: &str, output: Option<&str>) -> serde_json::Value {
    json!({
        "tool_id": tool_id, "name": tool_id, "version": "1.0.0",
        "description": "fixture", "input_schema": input, "output_schema": output,
        "requires": [], "estimated_time_ms": 0, "stateless": true,
        "streaming": false, "tags": [], "node_count": 1
    })
}

/// Python + Pydantic v2, or `None` (the fixture then skips).
fn python_with_pydantic() -> Option<String> {
    let py = python()?;
    tool_available(
        &py,
        &[
            "-c",
            "import pydantic, sys; sys.exit(int(pydantic.VERSION.split('.')[0]) != 2)",
        ],
    )
    .then_some(py)
}

/// Generate a Python package named `generated` under a fresh work dir.
fn generate_package(descriptors: serde_json::Value) -> TempDir {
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
    let output = AssertCommand::cargo_bin("net-mesh")
        .expect("cargo_bin")
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", home.path())
        .env("USERPROFILE", home.path())
        .args([
            "typegen",
            "generate",
            "--language",
            "python",
            "--from-snapshot",
            snap.to_str().expect("snap"),
            "--out",
            out.to_str().expect("out"),
        ])
        .output()
        .expect("invoke net-mesh");
    assert!(
        output.status.success(),
        "generate failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !stderr.contains("skipped"),
        "a fixture tool was skipped: {stderr}"
    );
    work
}

/// The probe prelude: imports the whole generated package (every tool
/// module executes) and defines `call(helper, request, reply)`, which runs
/// a call helper against an in-memory mesh that records the wire input and
/// answers with `reply`.
const PROBE_PRELUDE: &str = r#"
import asyncio, json, sys
sys.path.insert(0, ".")
import generated  # noqa: F401  (imports every tool package)

class Mesh:
    def __init__(self, reply):
        self.reply = reply
        self.sent = None
    async def call(self, tool_id, input):
        json.dumps(input)  # the wire value must be JSON-serializable
        self.sent = input
        return self.reply

def call(helper, request, reply=None):
    mesh = Mesh(reply)
    result = asyncio.run(helper(mesh, request))
    return mesh.sent, result
"#;

/// Run `PROBE_PRELUDE` + `body` in `work`, with Python `UserWarning`s as
/// errors; panic with its output on failure.
fn probe(py: &str, work: &Path, body: &str) {
    let script = format!("{PROBE_PRELUDE}\n{body}\n");
    let out = Command::new(py)
        // A Pydantic UserWarning on import (a field shadowing a `BaseModel`
        // attribute, a protected namespace) is a generator defect too.
        .args(["-W", "error::UserWarning", "-c", &script])
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .current_dir(work)
        .output()
        .expect("run python probe");
    assert!(
        out.status.success(),
        "python probe failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// `mypy --strict` (Pydantic plugin) over `consumer` in `work`, when mypy is
/// installed. Returns whether it ran.
fn mypy_strict(py: &str, work: &Path, consumer: &str) -> bool {
    if !tool_available(py, &["-m", "mypy", "--version"]) {
        eprintln!("mypy not installed; strict typing portion skipped");
        return false;
    }
    std::fs::write(work.join("consumer.py"), consumer).expect("consumer");
    std::fs::write(
        work.join("mypy.ini"),
        "[mypy]\nstrict = True\nplugins = pydantic.mypy\n",
    )
    .expect("mypy.ini");
    let out = Command::new(py)
        .args(["-m", "mypy", "--config-file", "mypy.ini", "consumer.py"])
        .current_dir(work)
        .output()
        .expect("run mypy");
    assert!(
        out.status.success(),
        "mypy --strict rejected the generated python:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    true
}

/// TG-08: a property name with quotes and a backslash (a `Field(alias=…)`),
/// enum members with a newline, a tab and NUL, and a description ending in
/// a quote all land in generated source. Before the fix the alias was
/// inserted raw and the newline was emitted literally inside a one-line
/// string, so the package did not even parse.
#[test]
fn quotes_backslashes_and_control_characters_are_escaped() {
    let Some(py) = python_with_pydantic() else {
        eprintln!("skipping: no python with pydantic v2");
        return;
    };
    let key = "say \"hi\"\\now";
    let input = json!({
        "type": "object",
        "description": "a description that ends in a quote\"",
        "properties": {
            key: {"type": "string"},
            "mode": {"enum": ["line1\nline2", "tab\there", "nul\u{0}"]}
        },
        "required": [key, "mode"]
    })
    .to_string();
    let work = generate_package(json!([descriptor("tg/eight", &input, None)]));
    probe(
        &py,
        work.path(),
        r#"
from generated.tg_eight import TgEightRequest, call_tg_eight
key = 'say "hi"\\now'
for mode in ["line1\nline2", "tab\there", "nul\x00"]:
    request = TgEightRequest.model_validate({key: "v", "mode": mode})
    sent, _ = call(call_tg_eight, request)
    assert sent == {key: "v", "mode": mode}, sent
assert TgEightRequest.__doc__ == 'a description that ends in a quote"', TgEightRequest.__doc__
"#,
    );
}

/// TG-09: explicitly supplied nulls reach the wire — a required nullable
/// field, an optional nullable one and one inside a nested object — while
/// a field never set stays absent. Before the fix the helper dumped with
/// `exclude_none=True` and sent `{"nested": {}}`.
#[test]
fn call_helper_sends_explicit_nulls_and_omits_unset_fields() {
    let Some(py) = python_with_pydantic() else {
        eprintln!("skipping: no python with pydantic v2");
        return;
    };
    let input = r#"{"type":"object","properties":{
        "x":{"type":["string","null"]},
        "opt":{"type":["integer","null"]},
        "nested":{"type":"object","properties":{"y":{"type":["string","null"]}},"required":["y"]},
        "skip":{"type":"string"}
    },"required":["x","nested"]}"#;
    let work = generate_package(json!([descriptor("tg/nine", input, None)]));
    probe(
        &py,
        work.path(),
        r#"
from generated.tg_nine import TgNineRequest, call_tg_nine
request = TgNineRequest.model_validate({"x": None, "opt": None, "nested": {"y": None}})
sent, _ = call(call_tg_nine, request)
assert sent == {"x": None, "opt": None, "nested": {"y": None}}, sent
"#,
    );
}

/// TG-06: tool ids that are Python reserved words still produce an
/// importable package. Before the fix the root initializer read
/// `from . import from as from`, a syntax error.
#[test]
fn keyword_tool_ids_produce_importable_packages() {
    let Some(py) = python_with_pydantic() else {
        eprintln!("skipping: no python with pydantic v2");
        return;
    };
    let input = r#"{"type":"object","properties":{"q":{"type":"string"}},"required":["q"]}"#;
    let work = generate_package(json!([
        descriptor("from", input, None),
        descriptor("class", input, None),
        descriptor("async", input, None),
    ]));
    probe(
        &py,
        work.path(),
        r#"
from generated.from_ import FromRequest, call_from_
from generated.class_ import ClassRequest, call_class_
from generated.async_ import AsyncRequest, call_async_
for model, helper, tool in [
    (FromRequest, call_from_, "from"),
    (ClassRequest, call_class_, "class"),
    (AsyncRequest, call_async_, "async"),
]:
    mesh = Mesh(None)
    asyncio.run(helper(mesh, model(q="x")))
    assert mesh.sent == {"q": "x"}, mesh.sent
import generated.from_.call as from_call
assert from_call.TOOL_ID == "from", from_call.TOOL_ID
"#,
    );
}

/// TG-04: distinct required wire properties that sanitize to one attribute
/// (`a-b` and `a_b`, `class` and `class_`) each keep a model field and
/// round-trip under their own wire names. Before the fix the later
/// declaration replaced the earlier one, so the model had one field for
/// two required properties and the dump lost a key.
#[test]
fn colliding_sanitized_property_names_round_trip() {
    let Some(py) = python_with_pydantic() else {
        eprintln!("skipping: no python with pydantic v2");
        return;
    };
    let input = r#"{"type":"object","properties":{
        "a-b":{"type":"string"},"a_b":{"type":"integer"},
        "class":{"type":"string"},"class_":{"type":"boolean"}
    },"required":["a-b","a_b","class","class_"]}"#;
    let work = generate_package(json!([descriptor("tg/four", input, Some(input))]));
    probe(
        &py,
        work.path(),
        r#"
from generated.tg_four import TgFourRequest, call_tg_four
wire = {"a-b": "s", "a_b": 1, "class": "c", "class_": True}
request = TgFourRequest.model_validate(wire)
sent, reply = call(call_tg_four, request, wire)
assert sent == wire, sent
assert reply.model_dump(by_alias=True) == wire, reply
"#,
    );
}

/// TG-05: valid identifiers Pydantic cannot use as field names. `_id`
/// (a private attribute, not a field), `model_config` (the model's own
/// configuration), `json` (a `BaseModel` method) and an optional `str`
/// (which shadows the `str` in its own annotation) all round-trip under
/// their wire names. Before the fix `_id` was silently dropped and
/// `model_config` broke the class.
#[test]
fn pydantic_reserved_property_names_round_trip() {
    let Some(py) = python_with_pydantic() else {
        eprintln!("skipping: no python with pydantic v2");
        return;
    };
    let input = r#"{"type":"object","properties":{
        "_id":{"type":"string"},"model_config":{"type":"string"},
        "json":{"type":"integer"},"str":{"type":"string"},"3d":{"type":"boolean"}
    },"required":["_id","model_config","json","3d"]}"#;
    let work = generate_package(json!([descriptor("tg/five", input, Some(input))]));
    probe(
        &py,
        work.path(),
        r#"
from generated.tg_five import TgFiveRequest, call_tg_five
wire = {"_id": "i", "model_config": "m", "json": 1, "str": "s", "3d": True}
request = TgFiveRequest.model_validate(wire)
sent, reply = call(call_tg_five, request, wire)
assert sent == wire, sent
assert reply.model_dump(by_alias=True) == wire, reply
TgFiveRequest.model_validate({k: v for k, v in wire.items() if k != "str"})
"#,
    );
}

/// TG-07: a definition that is an alias of a later definition's class
/// (`A = array of Z`, `Z` an object) imports. Before the fix `A` was
/// assigned before `class Z` existed, a NameError at import.
#[test]
fn aliases_declared_before_their_dependencies_import() {
    let Some(py) = python_with_pydantic() else {
        eprintln!("skipping: no python with pydantic v2");
        return;
    };
    let input = r##"{"type":"object","properties":{"a":{"$ref":"#/$defs/A"}},"required":["a"],
        "$defs":{"A":{"type":"array","items":{"$ref":"#/$defs/Z"}},
                 "Z":{"type":"object","properties":{"z":{"type":"string"}},"required":["z"]}}}"##;
    let work = generate_package(json!([descriptor("tg/seven", input, Some(input))]));
    probe(
        &py,
        work.path(),
        r#"
from generated.tg_seven import TgSevenRequest, call_tg_seven
wire = {"a": [{"z": "one"}, {"z": "two"}]}
sent, reply = call(call_tg_seven, TgSevenRequest.model_validate(wire), wire)
assert sent == wire, sent
assert reply.a[1].z == "two", reply
"#,
    );
}

/// TG-13: local refs whose pointer escapes a definition name
/// (`#/$defs/a~1b` names `a/b`, `#/$defs/c~0d` names `c~d`) resolve to the
/// generated definition. Before the fix the raw suffix was turned into a
/// symbol (`A1b`) that was never defined: NameError at import.
#[test]
fn escaped_json_pointer_refs_resolve() {
    let Some(py) = python_with_pydantic() else {
        eprintln!("skipping: no python with pydantic v2");
        return;
    };
    let input = r##"{"type":"object","properties":{
        "x":{"$ref":"#/$defs/a~1b"},"y":{"$ref":"#/$defs/c~0d"}
    },"required":["x","y"],"$defs":{
        "a/b":{"type":"object","properties":{"v":{"type":"string"}},"required":["v"]},
        "c~d":{"type":"array","items":{"type":"integer"}}
    }}"##;
    let work = generate_package(json!([descriptor("tg/thirteen", input, Some(input))]));
    probe(
        &py,
        work.path(),
        r#"
from generated.tg_thirteen import TgThirteenRequest, call_tg_thirteen
wire = {"x": {"v": "s"}, "y": [1, 2]}
sent, reply = call(call_tg_thirteen, TgThirteenRequest.model_validate(wire), wire)
assert sent == wire, sent
assert reply.x.v == "s" and reply.y == [1, 2], reply
"#,
    );
}

/// TG-02: input and output schemas each define `Payload` (a string in the
/// input, an integer in the output), and both define an identical enum
/// `Mode`. Each slot's `$ref` resolves to its own `Payload`; `Mode` is one
/// declaration. Before the fix both slots emitted `TgTwoPayload` into one
/// module, the output's replaced the input's, and the request rejected its
/// own valid string.
#[test]
fn input_and_output_definitions_resolve_in_their_own_slot() {
    let Some(py) = python_with_pydantic() else {
        eprintln!("skipping: no python with pydantic v2");
        return;
    };
    let input = r##"{"type":"object","properties":{"p":{"$ref":"#/$defs/Payload"},"m":{"$ref":"#/$defs/Mode"}},
        "required":["p","m"],"$defs":{"Payload":{"type":"string"},"Mode":{"enum":["a","b"]}}}"##;
    let output = r##"{"type":"object","properties":{"p":{"$ref":"#/$defs/Payload"},"m":{"$ref":"#/$defs/Mode"}},
        "required":["p","m"],"$defs":{"Payload":{"type":"integer"},"Mode":{"enum":["a","b"]}}}"##;
    let work = generate_package(json!([descriptor("tg/two", input, Some(output))]));
    probe(
        &py,
        work.path(),
        r#"
from generated.tg_two import TgTwoRequest, call_tg_two
sent, reply = call(call_tg_two, TgTwoRequest(p="s", m="a"), {"p": 7, "m": "b"})
assert sent == {"p": "s", "m": "a"}, sent
assert reply.p == 7 and isinstance(reply.p, int), reply
"#,
    );
}

/// TG-03: within one module, definitions `foo-bar` / `foo_bar` (both
/// `FooBar`), a definition named `Request` (the generated request's name)
/// and a definition `RequestX` (the name the inline object of property `x`
/// is hoisted to) each keep a declaration of their own. Before the fix
/// each later declaration replaced the earlier one.
#[test]
fn colliding_generated_symbols_are_allocated_distinct_names() {
    let Some(py) = python_with_pydantic() else {
        eprintln!("skipping: no python with pydantic v2");
        return;
    };
    let input = r##"{"type":"object","properties":{
        "a":{"$ref":"#/$defs/foo-bar"},"b":{"$ref":"#/$defs/foo_bar"},"c":{"$ref":"#/$defs/Request"},
        "d":{"$ref":"#/$defs/RequestX"},
        "x":{"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]}
    },"required":["a","b","c","d","x"],"$defs":{
        "foo-bar":{"type":"string"},"foo_bar":{"type":"integer"},
        "Request":{"type":"object","properties":{"r":{"type":"boolean"}},"required":["r"]},
        "RequestX":{"type":"object","properties":{"s":{"type":"string"}},"required":["s"]}
    }}"##;
    let work = generate_package(json!([descriptor("tg/three", input, Some(input))]));
    probe(
        &py,
        work.path(),
        r#"
from generated.tg_three import TgThreeRequest, call_tg_three
wire = {"a": "s", "b": 1, "c": {"r": True}, "d": {"s": "t"}, "x": {"n": 2}}
sent, reply = call(call_tg_three, TgThreeRequest.model_validate(wire), wire)
assert sent == wire, sent
assert reply.model_dump(by_alias=True) == wire, reply
"#,
    );
}

/// TG-12: object and array `const` / `enum` members. Before the fix
/// `{"const":{"ok":true}}` became `Literal[{"ok":true}]` — `true` is not a
/// Python name, so the module failed to import — and container enum
/// members were equally invalid `Literal` members.
#[test]
fn container_enum_and_const_values_import_and_validate() {
    let Some(py) = python_with_pydantic() else {
        eprintln!("skipping: no python with pydantic v2");
        return;
    };
    let input = r#"{"type":"object","properties":{
        "c":{"const":{"ok":true}},
        "e":{"enum":[[1,2],{"a":null},"x"]},
        "f":{"enum":[0.5,"half"]}
    },"required":["c","e","f"]}"#;
    let work = generate_package(json!([descriptor("tg/twelve", input, Some(input))]));
    probe(
        &py,
        work.path(),
        r#"
from generated.tg_twelve import TgTwelveRequest, call_tg_twelve
for e, f in [([1, 2], 0.5), ({"a": None}, "half"), ("x", 0.5)]:
    wire = {"c": {"ok": True}, "e": e, "f": f}
    sent, reply = call(call_tg_twelve, TgTwelveRequest.model_validate(wire), wire)
    assert sent == wire, sent
    assert reply.model_dump(by_alias=True) == wire, reply
"#,
    );
}

/// TG-14: an object's own `required` property beside an `allOf`, at the
/// root and on a property, is kept. Before the fix the parser returned
/// only the `allOf`, so the generated model accepted a request missing
/// `a` (and, for the property, typed it `Any`).
#[test]
fn composition_keeps_sibling_constraints() {
    let Some(py) = python_with_pydantic() else {
        eprintln!("skipping: no python with pydantic v2");
        return;
    };
    let input = r##"{"type":"object","properties":{"a":{"type":"string"},
        "inner":{"type":"object","properties":{"c":{"type":"integer"}},"required":["c"],"allOf":[{"$ref":"#/$defs/B"}]}},
        "required":["a","inner"],"allOf":[{"$ref":"#/$defs/B"}],
        "$defs":{"B":{"type":"object","properties":{"b":{"type":"string"}},"required":["b"]}}}"##;
    let work = generate_package(json!([descriptor("tg/fourteen", input, None)]));
    probe(
        &py,
        work.path(),
        r#"
from pydantic import ValidationError
from generated.tg_fourteen import TgFourteenRequest
wire = {"a": "x", "b": "y", "inner": {"b": "z", "c": 1}}
dumped = TgFourteenRequest.model_validate(wire).model_dump(by_alias=True, exclude_unset=True)
assert dumped == wire, dumped
for missing in [{"b": "y", "inner": wire["inner"]},
                {"a": "x", "b": "y", "inner": {"b": "z"}},
                {"a": "x", "inner": wire["inner"]}]:
    try:
        TgFourteenRequest.model_validate(missing)
    except ValidationError:
        pass
    else:
        raise AssertionError(f"accepted a request missing a required key: {missing}")
"#,
    );
}

/// TG-10: a root `$ref` to an object (input) and an `allOf` root (output)
/// are models: the helper dumps the request and validates the response.
/// Before the fix only a literal object root counted, so the helper handed
/// the client a model instance (not JSON-serializable) and returned the
/// raw response dict despite its model annotation.
#[test]
fn model_valued_roots_are_dumped_and_validated() {
    let Some(py) = python_with_pydantic() else {
        eprintln!("skipping: no python with pydantic v2");
        return;
    };
    let input = r##"{"$ref":"#/$defs/Payload","$defs":{"Payload":{"type":"object","properties":{"q":{"type":"string"}},"required":["q"]}}}"##;
    let output = r##"{"allOf":[{"$ref":"#/$defs/Base"},{"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]}],
        "$defs":{"Base":{"type":"object","properties":{"ok":{"type":"boolean"}},"required":["ok"]}}}"##;
    let work = generate_package(json!([descriptor("tg/ten", input, Some(output))]));
    probe(
        &py,
        work.path(),
        r#"
from generated.tg_ten import TgTenRequest, TgTenResponse, call_tg_ten
sent, reply = call(call_tg_ten, TgTenRequest(q="x"), {"ok": True, "n": 3})
assert sent == {"q": "x"}, sent
assert isinstance(reply, TgTenResponse) and reply.ok and reply.n == 3, reply
"#,
    );
}

/// TG-11: non-object roots — a string request and an array-of-models
/// response. The helper sends the string, validates the response into
/// models, and type-checks under `mypy --strict`. Before the fix the
/// client protocol took and returned `dict[str, Any]`: mypy rejected the
/// generated helper, and the array came back as raw dicts.
#[test]
fn non_object_roots_round_trip_and_typecheck() {
    let Some(py) = python_with_pydantic() else {
        eprintln!("skipping: no python with pydantic v2");
        return;
    };
    let input = r#"{"type":"string"}"#;
    let output = r##"{"type":"array","items":{"$ref":"#/$defs/Item"},
        "$defs":{"Item":{"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]}}}"##;
    let work = generate_package(json!([descriptor("tg/eleven", input, Some(output))]));
    probe(
        &py,
        work.path(),
        r#"
from generated.tg_eleven import call_tg_eleven
from generated.tg_eleven.models import TgElevenItem
sent, reply = call(call_tg_eleven, "hello", [{"n": 1}, {"n": 2}])
assert sent == "hello", sent
assert [type(r) for r in reply] == [TgElevenItem, TgElevenItem], reply
assert [r.n for r in reply] == [1, 2], reply
"#,
    );
    mypy_strict(
        &py,
        work.path(),
        r#"from typing import Any

from generated.tg_eleven import TgElevenResponse, call_tg_eleven


class Mesh:
    async def call(self, tool_id: str, input: Any) -> Any:
        return [{"n": 1}]


async def run() -> int:
    res: TgElevenResponse = await call_tg_eleven(Mesh(), "hello")
    return res[0].n
"#,
    );
}

/// TG-14 review: a `type` beside a `$ref` and `properties` beside a
/// `oneOf` are intersections that are not all models. Python lowered every
/// such intersection to `Any`, so the request field accepted any value and
/// the response came back as a raw dict. Now the primitive beside the ref is
/// dropped (the ref carries the value set) and the object distributes over
/// the union: each branch is a class with both sides' fields.
#[test]
fn primitive_and_union_siblings_keep_their_types() {
    let Some(py) = python_with_pydantic() else {
        eprintln!("skipping: no python with pydantic v2");
        return;
    };
    let input = r##"{"type":"object","properties":{"mode":{"type":"string","$ref":"#/$defs/Mode"}},
        "required":["mode"],"$defs":{"Mode":{"enum":["a","b"]}}}"##;
    let output = r##"{"type":"object","properties":{"kind":{"enum":["cat","dog"]}},"required":["kind"],
        "oneOf":[{"$ref":"#/$defs/Cat"},{"$ref":"#/$defs/Dog"}],
        "$defs":{"Cat":{"type":"object","properties":{"purrs":{"type":"boolean"}},"required":["purrs"]},
                 "Dog":{"type":"object","properties":{"barks":{"type":"boolean"}},"required":["barks"]}}}"##;
    let work = generate_package(json!([descriptor("tg/narrow", input, Some(output))]));
    probe(
        &py,
        work.path(),
        r#"
from pydantic import ValidationError
from generated.tg_narrow import TgNarrowRequest, call_tg_narrow
from generated.tg_narrow.models import TgNarrowCat, TgNarrowDog
try:
    TgNarrowRequest.model_validate({"mode": "c"})
except ValidationError:
    pass
else:
    raise AssertionError("a mode outside the referenced enum was accepted")
sent, reply = call(call_tg_narrow, TgNarrowRequest(mode="a"), {"kind": "cat", "purrs": True})
assert sent == {"mode": "a"}, sent
assert isinstance(reply, TgNarrowCat) and reply.kind == "cat" and reply.purrs, reply
_, reply = call(call_tg_narrow, TgNarrowRequest(mode="b"), {"kind": "dog", "barks": False})
assert isinstance(reply, TgNarrowDog) and reply.kind == "dog", reply
for bad in [{"purrs": True}, {"kind": "cat"}]:
    try:
        call(call_tg_narrow, TgNarrowRequest(mode="a"), bad)
    except ValidationError:
        pass
    else:
        raise AssertionError(f"accepted a response missing a required key: {bad}")
"#,
    );
    mypy_strict(
        &py,
        work.path(),
        r#"from typing import Any

from generated.tg_narrow import TgNarrowRequest, TgNarrowResponse, call_tg_narrow


class Mesh:
    async def call(self, tool_id: str, input: Any) -> Any:
        return {"kind": "cat", "purrs": True}


async def run() -> str:
    res: TgNarrowResponse = await call_tg_narrow(Mesh(), TgNarrowRequest(mode="a"))
    return res.kind
"#,
    );
}

/// TG-14 review: a sibling `required` naming a property only the `$ref`
/// member declares, and a property two inline `allOf` members declare
/// differently. Before the fix the generated Request accepted `{}` (the
/// inherited `b` stayed optional) and `n: 3` (only the first member's
/// `integer` was kept, not the second's `enum`).
#[test]
fn all_of_keeps_inherited_required_and_both_duplicate_constraints() {
    let Some(py) = python_with_pydantic() else {
        eprintln!("skipping: no python with pydantic v2");
        return;
    };
    let input = r##"{"allOf":[{"$ref":"#/$defs/B"},
            {"type":"object","properties":{"n":{"type":"integer"}}},
            {"type":"object","properties":{"n":{"enum":[1,2]}}}],
        "required":["b"],
        "$defs":{"B":{"type":"object","properties":{"b":{"type":"string"}}}}}"##;
    let work = generate_package(json!([descriptor("tg/inherit", input, None)]));
    probe(
        &py,
        work.path(),
        r#"
from pydantic import ValidationError
from generated.tg_inherit import TgInheritRequest, call_tg_inherit
sent, _ = call(call_tg_inherit, TgInheritRequest(b="x", n=2))
assert sent == {"b": "x", "n": 2}, sent
for bad in [{}, {"n": 1}, {"b": "x", "n": 3}]:
    try:
        TgInheritRequest.model_validate(bad)
    except ValidationError:
        pass
    else:
        raise AssertionError(f"accepted {bad}")
"#,
    );
    mypy_strict(
        &py,
        work.path(),
        r#"from generated.tg_inherit import TgInheritRequest


def build() -> TgInheritRequest:
    return TgInheritRequest(b="x")
"#,
    );
}

/// TG-14 review: an object that declares no properties — a `oneOf` branch
/// with only `required`, a bare `type: object` response — was a Pydantic
/// model with no fields and the default `extra="ignore"`: validation
/// discarded every key, so the helper sent `{}` and returned an empty
/// response. Such a model is now open, and a `required` name is a required
/// field.
#[test]
fn objects_declaring_no_properties_keep_their_keys() {
    let Some(py) = python_with_pydantic() else {
        eprintln!("skipping: no python with pydantic v2");
        return;
    };
    let input = r#"{"type":"object","properties":{
        "src":{"oneOf":[{"required":["url"]},{"required":["path"]}]}
    },"required":["src"]}"#;
    let output = r#"{"type":"object"}"#;
    let work = generate_package(json!([descriptor("tg/open", input, Some(output))]));
    probe(
        &py,
        work.path(),
        r#"
from pydantic import ValidationError
from generated.tg_open import TgOpenRequest, TgOpenResponse, call_tg_open
for src in [{"url": "u"}, {"path": "p", "mode": 1}]:
    request = TgOpenRequest.model_validate({"src": src})
    sent, reply = call(call_tg_open, request, {"id": 7, "tags": ["a"]})
    assert sent == {"src": src}, sent
    assert isinstance(reply, TgOpenResponse), reply
    assert reply.model_dump() == {"id": 7, "tags": ["a"]}, reply
try:
    TgOpenRequest.model_validate({"src": {"other": 1}})
except ValidationError:
    pass
else:
    raise AssertionError("accepted a src with neither required key")
"#,
    );
}

/// TG-09 review: every optional field is annotated `T | None = None`, so
/// `None` is how a caller writes "not set". With `exclude_unset` alone,
/// `Request(q="a", limit=None)` sent `{"q": "a", "limit": null}`, which the
/// schema (`limit: integer`) does not allow. A field whose schema admits
/// null still sends an explicit `None`; the `$ref`, nested-model,
/// `allOf`-subclass and `model_validate` paths behave the same way.
#[test]
fn none_on_a_non_nullable_optional_field_is_not_sent() {
    let Some(py) = python_with_pydantic() else {
        eprintln!("skipping: no python with pydantic v2");
        return;
    };
    let input = r##"{"type":"object","properties":{
        "q":{"type":"string"},
        "limit":{"type":"integer"},
        "opt":{"type":["integer","null"]},
        "mode":{"$ref":"#/$defs/Mode"},
        "nmode":{"$ref":"#/$defs/NMode"},
        "nested":{"type":"object","properties":{"y":{"type":"string"},"z":{"type":["string","null"]}}},
        "sub":{"allOf":[{"$ref":"#/$defs/Base"},{"type":"object","properties":{"own":{"type":"integer"}}}]}
    },"required":["q"],"$defs":{
        "Mode":{"enum":["a","b"]},
        "NMode":{"enum":["a",null]},
        "Base":{"type":"object","properties":{"inherited":{"type":"string"}}}
    }}"##;
    let work = generate_package(json!([descriptor("tg/unset", input, None)]));
    probe(
        &py,
        work.path(),
        r#"
from generated.tg_unset import TgUnsetRequest, call_tg_unset
from generated.tg_unset.models import TgUnsetRequestNested, TgUnsetRequestSub
request = TgUnsetRequest(
    q="a", limit=None, opt=None, mode=None, nmode=None,
    nested=TgUnsetRequestNested(y=None, z=None),
    sub=TgUnsetRequestSub(inherited=None, own=None),
)
sent, _ = call(call_tg_unset, request)
assert sent == {"q": "a", "opt": None, "nmode": None, "nested": {"z": None}, "sub": {}}, sent
validated = TgUnsetRequest.model_validate({"q": "a", "limit": None, "opt": None})
sent, _ = call(call_tg_unset, validated)
assert sent == {"q": "a", "opt": None}, sent
sent, _ = call(call_tg_unset, TgUnsetRequest(q="a", limit=3))
assert sent == {"q": "a", "limit": 3}, sent
"#,
    );
}
