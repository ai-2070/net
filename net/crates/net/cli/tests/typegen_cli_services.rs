//! `net-mesh typegen` over described nRPC services
//! (NRPC_SERVICE_RETURN_TYPES_PLAN, phase 7).
//!
//! A service is described when its provider announced a request or response
//! schema for it. These tests drive the real binary over a snapshot that
//! holds a tool and two described services, and check three things:
//!
//! - **Services are opt-in.** A run that names none writes exactly the
//!   files it wrote before services existed.
//! - **The generated code holds.** The TypeScript type-checks under
//!   `tsc --strict` against a client shaped like the real `TypedMeshRpc`,
//!   and the Python runs and passes `mypy --strict`. Those two parts skip
//!   when the toolchain is absent; CI's `cli-tests` job installs both.
//! - **A change of contract is reported** by `typegen diff`, and a breaking
//!   change to a service gates `--exit-code` like a tool's.

use std::path::Path;
use std::process::Command;

use assert_cmd::Command as AssertCommand;
use serde_json::{json, Value};
use tempfile::TempDir;

const SUMMARIZE_REQUEST: &str = r#"{"type":"object","properties":{"text":{"type":"string"},"max_words":{"type":"integer"}},"required":["text"]}"#;
const SUMMARIZE_REPLY: &str =
    r#"{"type":"object","properties":{"summary":{"type":"string"}},"required":["summary"]}"#;
const TICK: &str =
    r#"{"type":"object","properties":{"seq":{"type":"integer"}},"required":["seq"]}"#;

fn tool() -> Value {
    json!({
        "tool_id": "acme/web_search", "name": "Web Search", "version": "1.2.0",
        "description": "fixture",
        "input_schema": r#"{"type":"object","properties":{"query":{"type":"string"}},"required":["query"]}"#,
        "output_schema": null,
        "requires": [], "estimated_time_ms": 0, "stateless": true,
        "streaming": false, "tags": [], "node_count": 1
    })
}

/// A unary JSON service with both schemas and a contract.
fn summarize(contract: &str, reply: &str) -> Value {
    json!({
        "service": "acme.summarize", "contract": contract, "codec": "json",
        "input_schema": SUMMARIZE_REQUEST, "output_schema": reply,
        "fingerprint": "89ae0c161751acf0b92b5fd71733e419", "node_count": 2
    })
}

/// A service that describes only what it returns, and names no contract.
fn ticker() -> Value {
    json!({
        "service": "clock/ticks", "codec": "json", "output_schema": TICK,
        "fingerprint": "61189256a95201be2aa34739a5c3f66b", "node_count": 1
    })
}

fn snapshot(descriptors: Value, services: Value) -> Vec<u8> {
    let mut snapshot = json!({
        "format_version": 1,
        "captured_at": "2026-12-18T10:00:00Z",
        "source_query": { "tags": [], "tools": [] },
        "descriptors": descriptors,
    });
    // A snapshot that captured no service has no `services` key at all.
    if services.as_array().is_some_and(|s| !s.is_empty()) {
        snapshot["services"] = services;
    }
    serde_json::to_vec_pretty(&snapshot).expect("serialize snapshot")
}

fn net_mesh(home: &Path) -> AssertCommand {
    let mut cmd = AssertCommand::cargo_bin("net-mesh").expect("cargo_bin");
    cmd.env("HOME", home)
        .env("XDG_CONFIG_HOME", home)
        .env("USERPROFILE", home);
    cmd
}

/// A work dir holding `tools.snapshot` (the tool and both services).
fn workdir() -> TempDir {
    let work = TempDir::new().expect("work");
    std::fs::write(
        work.path().join("tools.snapshot"),
        snapshot(
            json!([tool()]),
            json!([summarize("2", SUMMARIZE_REPLY), ticker()]),
        ),
    )
    .expect("write snapshot");
    work
}

/// Run `typegen generate` from the work dir's snapshot into `generated/`.
fn generate(work: &Path, language: &str, extra: &[&str]) -> std::process::Output {
    let home = TempDir::new().expect("home");
    let out = work.join("generated");
    let _ = std::fs::remove_dir_all(&out);
    net_mesh(home.path())
        .args([
            "--output",
            "json",
            "typegen",
            "generate",
            "--language",
            language,
        ])
        .args([
            "--from-snapshot",
            work.join("tools.snapshot").to_str().expect("snap"),
        ])
        .args(["--out", out.to_str().expect("out")])
        .args(extra)
        .output()
        .expect("invoke net-mesh")
}

fn generate_ok(work: &Path, language: &str, extra: &[&str]) -> Value {
    let output = generate(work, language, extra);
    assert!(
        output.status.success(),
        "generate failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("generate prints its result as JSON")
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
}

/// A run that names no service writes what it always wrote: the tool, no
/// `services/` directory, and no mention of services in its result or its
/// metadata file — even though the snapshot holds two.
///
/// Inverse: make services default-on in `ServiceArgs::selection` — the
/// `services/` directory appears and this fails.
#[test]
fn a_run_that_names_no_service_is_unchanged() {
    let work = workdir();
    let result = generate_ok(work.path(), "ts", &[]);
    assert_eq!(result["tool_count"], 1);
    assert!(result.get("service_count").is_none(), "{result}");

    let out = work.path().join("generated");
    assert!(out.join("tools/acme_web_search.ts").exists());
    assert!(!out.join("services").exists());
    assert_eq!(
        read(&out.join("index.ts")),
        "// Auto-generated by `net-mesh typegen`. Do not edit by hand.\n\
         export * from \"./tools/acme_web_search\";\n"
    );
    assert!(!read(&out.join("meta.json")).contains("services"));
}

/// Naming services selects them alone; `--all-tools` adds the tools back;
/// a service the snapshot does not hold is an error, not an empty run.
#[test]
fn services_are_selected_by_name_or_all_at_once() {
    let work = workdir();
    let out = work.path().join("generated");

    let result = generate_ok(work.path(), "ts", &["--service", "acme.summarize"]);
    assert_eq!(result["tool_count"], 0);
    assert_eq!(result["service_count"], 1);
    assert!(out.join("services/acme_summarize.ts").exists());
    assert!(!out.join("services/clock_ticks.ts").exists());
    assert!(!out.join("tools").exists());

    let result = generate_ok(work.path(), "ts", &["--all-services", "--all-tools"]);
    assert_eq!(result["tool_count"], 1);
    assert_eq!(result["service_count"], 2);
    let index = read(&out.join("index.ts"));
    assert!(index.contains("./tools/acme_web_search"), "{index}");
    assert!(index.contains("./services/acme_summarize"), "{index}");
    assert!(index.contains("./services/clock_ticks"), "{index}");
    let meta: Value = serde_json::from_str(&read(&out.join("meta.json"))).expect("meta.json");
    assert_eq!(meta["modules"], json!(["acme_web_search"]));
    assert_eq!(meta["services"], json!(["acme_summarize", "clock_ticks"]));

    let output = generate(work.path(), "ts", &["--service", "absent"]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("no described service named: absent"),
        "{stderr}"
    );
}

/// A tool id is an nRPC service name, so one name can be both a tool and a
/// described service. Generating both would export the same names twice;
/// the run is refused and says which name.
#[test]
fn one_name_selected_as_tool_and_service_is_refused() {
    let work = TempDir::new().expect("work");
    let mut same = summarize("2", SUMMARIZE_REPLY);
    same["service"] = json!("acme/web_search");
    std::fs::write(
        work.path().join("tools.snapshot"),
        snapshot(json!([tool()]), json!([same])),
    )
    .expect("write snapshot");

    let output = generate(work.path(), "ts", &["--all-services", "--all-tools"]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("`acme/web_search` is selected both as a tool and as a described service"),
        "{stderr}"
    );
    assert!(
        !work.path().join("generated").exists(),
        "nothing is written"
    );
}

/// `typegen diff` reports a service's change of contract, and a breaking
/// change to its reply gates `--exit-code` exactly as a tool's does.
#[test]
fn diff_reports_a_change_of_contract() {
    let work = TempDir::new().expect("work");
    let home = TempDir::new().expect("home");
    let (from, to) = (
        work.path().join("from.snapshot"),
        work.path().join("to.snapshot"),
    );
    std::fs::write(
        &from,
        snapshot(
            json!([]),
            json!([summarize("2", SUMMARIZE_REPLY), ticker()]),
        ),
    )
    .expect("from");
    // The contract moved, and the reply lost its `summary` field.
    let reply = r#"{"type":"object","properties":{"digest":{"type":"string"}}}"#;
    std::fs::write(&to, snapshot(json!([]), json!([summarize("3", reply)]))).expect("to");

    let diff = |extra: &[&str]| {
        net_mesh(home.path())
            .args(["--output", "text", "typegen", "diff"])
            .args(["--from", from.to_str().expect("from")])
            .args(["--to", to.to_str().expect("to")])
            .args(extra)
            .output()
            .expect("invoke net-mesh")
    };

    let output = diff(&[]);
    assert!(output.status.success(), "a diff alone does not fail");
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(text.contains("Removed services (1):"), "{text}");
    assert!(
        text.contains("  - clock/ticks          [BREAKING]"),
        "{text}"
    );
    assert!(text.contains("Service changes (1):"), "{text}");
    assert!(text.contains("    - contract: 2 → 3\n"), "{text}");
    assert!(text.contains("output.summary"), "{text}");
    assert!(text.contains("[BREAKING]"), "{text}");

    let gated = diff(&["--exit-code"]);
    assert_eq!(gated.status.code(), Some(14), "breaking changes gate CI");

    // Unchanged services are no difference.
    let same = net_mesh(home.path())
        .args(["--output", "text", "typegen", "diff"])
        .args(["--from", from.to_str().expect("from")])
        .args(["--to", from.to_str().expect("from")])
        .args(["--exit-code"])
        .output()
        .expect("invoke net-mesh");
    assert!(same.status.success());
    assert_eq!(String::from_utf8_lossy(&same.stdout), "No differences.\n");
}

// ── downstream: the generated code type-checks and runs ─────────────

/// A working `tsc` ≥ 5: `$TYPEGEN_TSC`, `tsc`, or `npx --no-install tsc`.
fn find_tsc() -> Option<(String, Vec<String>)> {
    let mut candidates: Vec<(String, Vec<String>)> = Vec::new();
    if let Ok(custom) = std::env::var("TYPEGEN_TSC") {
        candidates.push((custom, vec![]));
    }
    candidates.push(("tsc".into(), vec![]));
    candidates.push(("tsc.cmd".into(), vec![]));
    candidates.push(("npx".into(), vec!["--no-install".into(), "tsc".into()]));
    candidates.push(("npx.cmd".into(), vec!["--no-install".into(), "tsc".into()]));
    candidates.into_iter().find(|(program, args)| {
        Command::new(program)
            .args(args)
            .arg("--version")
            .output()
            .ok()
            .filter(|out| out.status.success())
            .and_then(|out| {
                String::from_utf8_lossy(&out.stdout)
                    .split_whitespace()
                    .last()?
                    .split('.')
                    .next()?
                    .parse::<u32>()
                    .ok()
            })
            .is_some_and(|major| major >= 5)
    })
}

/// The generated TypeScript type-checks under `tsc --strict`, and its
/// helper accepts a client shaped like the real `TypedMeshRpc`: a generic
/// `callService` with an optional third argument. A reply field the
/// provider did not declare is a type error.
#[test]
fn generated_service_typescript_typechecks() {
    let Some((tsc, tsc_args)) = find_tsc() else {
        eprintln!("skipping: no tsc found (set TYPEGEN_TSC or install typescript)");
        return;
    };
    let work = workdir();
    generate_ok(work.path(), "ts", &["--all-services", "--all-tools"]);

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
    std::fs::write(
        work.path().join("consumer.ts"),
        r#"import {
  AcmeSummarizeMeta,
  ClockTicksMeta,
  callAcmeSummarize,
  callAcmeWebSearch,
  callClockTicks,
} from "./generated/index";
import type {
  AcmeSummarizeRequest,
  AcmeSummarizeResponse,
  ClockTicksRequest,
  ClockTicksResponse,
} from "./generated/index";

// The real client's shape: generic, with call options the helper omits.
declare class TypedMeshRpc {
  callService<Req = unknown, Resp = unknown>(
    service: string,
    request: Req,
    opts?: { deadlineMs?: number },
  ): Promise<Resp>;
}
declare const rpc: TypedMeshRpc;
declare const mesh: { call: (tool: string, input: unknown) => Promise<unknown> };

const request: AcmeSummarizeRequest = { text: "net mesh", max_words: 20 };
// @ts-expect-error `text` is required by the declared request schema.
const incomplete: AcmeSummarizeRequest = { max_words: 20 };
void incomplete;

// What the provider declared is available as literal types.
const contract: "2" = AcmeSummarizeMeta.contract;
const service: "acme.summarize" = AcmeSummarizeMeta.service;
const noContract: null = ClockTicksMeta.contract;
void contract; void service; void noContract;

export async function run(): Promise<string> {
  const reply: AcmeSummarizeResponse = await callAcmeSummarize(rpc, request);
  // @ts-expect-error the provider declared no `digest` in its reply.
  void reply.digest;

  // Only the reply is described: the request is any value.
  const anything: ClockTicksRequest = { whatever: 1 };
  const tick: ClockTicksResponse = await callClockTicks(rpc, anything);
  const seq: number = tick.seq;
  void seq;

  await callAcmeWebSearch(mesh, { query: "tools still generate" });
  return reply.summary;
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

/// Python with Pydantic v2, or `None` (the test then skips).
fn python_with_pydantic() -> Option<String> {
    ["python", "python3", "py"]
        .into_iter()
        .map(String::from)
        .find(|py| {
            Command::new(py)
                .args([
                    "-c",
                    "import pydantic, sys; sys.exit(int(pydantic.VERSION.split('.')[0]) != 2)",
                ])
                .output()
                .map(|o| o.status.success())
                .unwrap_or(false)
        })
}

/// The generated Python imports and runs: the blocking helper and the
/// awaitable one both send the request by service name as JSON-ready data
/// and validate the reply into the declared model, and a reply that breaks
/// the declared schema is rejected by the model. Then `mypy --strict`
/// accepts a consumer, when mypy is installed.
#[test]
fn generated_service_python_runs_and_typechecks() {
    let Some(py) = python_with_pydantic() else {
        eprintln!("skipping: no python with pydantic v2");
        return;
    };
    let work = workdir();
    generate_ok(work.path(), "python", &["--all-services", "--all-tools"]);

    let script = r#"
import asyncio, json, sys
sys.path.insert(0, ".")
import generated  # noqa: F401  (imports every package)
from pydantic import ValidationError
from generated.acme_summarize import (
    AcmeSummarizeRequest, AcmeSummarizeResponse, call_acme_summarize,
    call_acme_summarize_async, SERVICE, CONTRACT, CODEC, SCHEMA_FINGERPRINT,
)
from generated import clock_ticks

assert (SERVICE, CONTRACT, CODEC) == ("acme.summarize", "2", "json")
assert SCHEMA_FINGERPRINT == "89ae0c161751acf0b92b5fd71733e419"
assert clock_ticks.CONTRACT is None

class Rpc:
    def __init__(self, reply):
        self.reply, self.sent = reply, None
    def call_service(self, service, request):
        json.dumps(request)  # the wire value must be JSON-serializable
        self.sent = (service, request)
        return self.reply

class AsyncRpc(Rpc):
    async def call_service(self, service, request):
        return Rpc.call_service(self, service, request)

request = AcmeSummarizeRequest(text="net mesh")
rpc = Rpc({"summary": "short"})
reply = call_acme_summarize(rpc, request)
assert isinstance(reply, AcmeSummarizeResponse) and reply.summary == "short"
# An unset optional field is omitted, as in a tool's helper.
assert rpc.sent == ("acme.summarize", {"text": "net mesh"}), rpc.sent

arpc = AsyncRpc({"summary": "awaited"})
reply = asyncio.run(call_acme_summarize_async(arpc, request))
assert reply.summary == "awaited" and arpc.sent == rpc.sent

# The declared schema is enforced on what comes back.
try:
    call_acme_summarize(Rpc({"digest": "no summary"}), request)
except ValidationError:
    pass
else:
    raise AssertionError("a reply without `summary` validated")

# Only the reply is described: any request is sent as it is.
ticks = Rpc({"seq": 7})
tick = clock_ticks.call_clock_ticks(ticks, {"whatever": 1})
assert tick.seq == 7 and ticks.sent == ("clock/ticks", {"whatever": 1})
"#;
    let out = Command::new(&py)
        .args(["-W", "error::UserWarning", "-c", script])
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .current_dir(work.path())
        .output()
        .expect("run python");
    assert!(
        out.status.success(),
        "the generated python failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );

    let has_mypy = Command::new(&py)
        .args(["-m", "mypy", "--version"])
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false);
    if !has_mypy {
        eprintln!("mypy not installed; strict typing portion skipped");
        return;
    }
    std::fs::write(
        work.path().join("consumer.py"),
        r#"from __future__ import annotations
from typing import Any

from generated.acme_summarize import (
    AcmeSummarizeRequest,
    AcmeSummarizeResponse,
    call_acme_summarize,
    call_acme_summarize_async,
)


class Rpc:
    def call_service(self, service: str, request: Any, opts: Any = None) -> Any:
        return {"summary": "s"}


class AsyncRpc:
    async def call_service(self, service: str, request: Any, opts: Any = None) -> Any:
        return {"summary": "s"}


def run() -> str:
    reply: AcmeSummarizeResponse = call_acme_summarize(
        Rpc(), AcmeSummarizeRequest(text="t")
    )
    return reply.summary


async def run_async() -> str:
    reply = await call_acme_summarize_async(AsyncRpc(), AcmeSummarizeRequest(text="t"))
    return reply.summary
"#,
    )
    .expect("consumer");
    std::fs::write(
        work.path().join("mypy.ini"),
        "[mypy]\nstrict = True\nplugins = pydantic.mypy\n",
    )
    .expect("mypy.ini");
    let out = Command::new(&py)
        .args(["-m", "mypy", "--config-file", "mypy.ini", "consumer.py"])
        .current_dir(work.path())
        .output()
        .expect("run mypy");
    assert!(
        out.status.success(),
        "mypy --strict rejected the generated python:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}
