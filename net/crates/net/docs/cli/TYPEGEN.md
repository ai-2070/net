# `net-mesh typegen` — typed bindings from tool descriptors

`net-mesh typegen` generates language-specific typed bindings (TypeScript,
Python) from the `ToolDescriptor`s a mesh advertises — so code written
against discovered tools gets autocomplete, type-checking, and hover docs
instead of dynamic `dict` / `object` access. It consumes the JSON Schema
(draft 2020-12) the descriptors already carry; it does not invent a schema
language or a runtime API (you still call tools through the SDK).

> Binary name: the CLI ships as `net-mesh`.

---

## 1. Quick start

```sh
# 1. Pin the currently-discoverable tools into a snapshot (live, needs a
#    mesh target — same attach flags as `net aggregator` / `net transfer`).
$ net-mesh typegen snapshot \
    --node-addr <ip:port> --node-pubkey <hex> --node-id <N> --psk-hex <hex> \
    --out ./tools.snapshot

# 2. Generate bindings from the snapshot (offline, reproducible).
$ net-mesh typegen generate --language ts --from-snapshot ./tools.snapshot --out ./generated
$ net-mesh typegen generate --language python --from-snapshot ./tools.snapshot --out ./py_generated
```

```ts
// TypeScript: import the generated module and call the tool.
import { callAcmeWebSearch, AcmeWebSearchRequest } from "./generated";
const req: AcmeWebSearchRequest = { query: "net mesh", max_results: 5 };
const res = await callAcmeWebSearch(mesh, req); // res is typed
```

```python
# Python: build a validated request, call, get a validated response.
from py_generated.acme_web_search import AcmeWebSearchRequest, call_acme_web_search
res = await call_acme_web_search(mesh, AcmeWebSearchRequest(query="net mesh", max_results=5))
```

---

## 2. Verbs

| Verb | What it does |
|------|--------------|
| `generate --language <ts\|python>` | Emit bindings for matching tools into `--out`. |
| `snapshot` | Pin discoverable tools into a JSON snapshot for reproducible regeneration. |
| `diff --from <a> --to <b>` | Show the schema-evolution diff between two snapshots. |

### Sources

`generate` and `snapshot` get descriptors from one of two places:

- **Live discovery** — pass the remote-attach flags (`--node-addr`,
  `--node-pubkey`, `--node-id`, `--psk-hex`, each defaultable in the
  profile). The CLI joins the mesh, lets the capability fold populate, then
  reads provider-attributed capability entries. Explicit `--tool` IDs must all be observed after
  filtering within five seconds; unrelated tools cannot end the wait.
  Missing IDs fail with exit 7 before snapshot/generated output is written.
  Without IDs, discovery observes the full five-second window. This is a
  bounded observation, not a complete mesh inventory or proof of absence.
  An explicit global `--timeout` can shorten the wait using the remaining
  budget after attachment; it does not extend the discovery window.
- **Snapshot** — `generate --from-snapshot <file>` regenerates from a pinned
  capture. Offline and deterministic; this is the path CI and tests use.

Live acquisition fetches a missing input schema from the exact advertising
provider using `tool.metadata.fetch`. If that provider advertises the metadata
service, a missing output schema also triggers a fetch; an output still absent
in the full response remains optional. Legacy inline-input tools without that
service can retain an absent output. Returned tool ID, version, tags and any
already-inline schemas must agree with the selected advertisement.

Conflicting selected advertisements (including versions) fail before output.
Identical replicas use the lowest node ID, with no fallback or CLI retry on
fetch failure. Snapshot v1 stays unchanged: provenance selects the live RPC,
but provider IDs are not persisted as an offline routing guarantee.

An explicit `--timeout` shares its remaining budget across attachment,
observation and all metadata fetches. If omitted, acquisition after attachment
has one 30-second limit; observation still lasts at most five seconds and SDK
RPC limits still apply. Schema/metadata failure preserves existing output.
Publication after successful acquisition is not a crash-atomic transaction.
Metadata uses the existing unary RPC transport. Updated native peers negotiate
responses up to 1 MiB **including encoded status and headers**, split into bounded
packets; the 8 KiB packet limit is unchanged. A roughly 22 KB live contract is
covered, including offline regeneration after provider shutdown. Incomplete
responses never become successful metadata. Older providers may still refuse
responses above the single-packet limit. Over-limit responses return an explicit
RPC size error. The handler may have completed; do not automatically retry.
The [bounded response contract](../NRPC_LARGE_RESPONSES.md) describes sender
admission limits, transfer deadlines and cancellation after handler completion.

### Filtering

`--tag <T>...` keeps a tool if ANY of its tags match; `--tool <ID>...` keeps
exact tool ids. Both apply to live and snapshot sources. When both groups
are supplied, a tool must match both. Live discovery requires every requested
ID to pass that intersection; offline filtering remains a subset operation.

---

## 3. Output layout

**TypeScript (`--out ./generated/`):**
```
generated/
  tools/<tool_id>.ts   # request/response interfaces, $defs, a Meta const, a call helper
  index.ts             # re-exports every tool module
  meta.json            # generator metadata
```
> One `.ts` per tool (not a `.d.ts` + `.ts` split): a `foo.d.ts` is the
> ambient declaration file *for* `foo.ts` — the same module — so the runtime
> `Meta` const can't live in a `.d.ts`. A single `.ts` is correct and
> tsc-strict-clean.

**Python (`--out ./generated/`):**
```
generated/
  __init__.py          # re-exports each tool package
  <tool_id>/
    __init__.py
    models.py          # Pydantic v2 models (request / response / $defs)
    models.pyi         # type stubs
    call.py            # typed call helper
  _meta.json
```

Tool ids usually contain `/`; writers map every character outside
`[A-Za-z0-9_]` to `_` for file/module names and keep the original id in the
generated metadata + call helper. A Python package name that would be a
reserved word gets a trailing `_` (tool `from` → package `from_`, helper
`call_from_`). Two ids that map to one module name, or (TypeScript) to one
type prefix (`a_b` / `a__b` → `AB…`), are refused before anything is
written.

### Generated names

- Types are `{Prefix}Request` / `{Prefix}Response`, and each `$defs` entry
  is `{Prefix}{Name}`. The input and output schemas are separate
  namespaces: a definition both define *differently* becomes
  `{Prefix}Input{Name}` and `{Prefix}Output{Name}`; one defined
  identically in both is declared once.
- A name already in use — another definition that sanitizes alike
  (`foo-bar` / `foo_bar`), a generated name (`Request`), a hoisted Python
  class, or (TypeScript) another tool's export in the shared `index.ts` —
  is never rebound: the later symbol takes `{Name}2`, `{Name}3`, ….
- Python fields keep the wire name as the attribute when Pydantic can use
  it. Otherwise the attribute is sanitized and the wire name kept as
  `Field(alias=…)`: invalid identifiers, keywords, a leading underscore
  (`_id` → `id`), `model_*` names and `BaseModel` attributes
  (`model_config` → `field_model_config`, `json` → `json_`), and names of
  types the annotations use (`str` → `str_`). Two properties never share
  an attribute (`a-b` beside `a_b` → `a_b_2`).
- The Python call helper sends what the caller set: unset fields are
  omitted, and an explicit `None` is sent as `null` when the field's
  schema admits null. Every optional field is annotated `T | None = None`,
  so on an optional field whose schema does not admit null, `None` (set
  in the constructor or by `model_validate`) means "not set" and is
  omitted rather than sent as a `null` the provider would reject. A non-object request or
  response (a string, an array, a union) goes through a Pydantic
  `TypeAdapter` of its declared type, and the structural client takes and
  returns JSON values.

The mesh-client interface used by the call helpers is **structural** (TS:
`{ call(tool, input): Promise<unknown> }`; Python: a `Protocol`), so the
generated code never pins to a specific SDK version — you wire your own
client.

---

## 4. Snapshot workflow

Snapshots are JSON, pretty-printed with stable key ordering so they diff
cleanly in source control. Commit them alongside the code that depends on
the generated types; regenerate from the committed snapshot in CI so the
build output doesn't drift with the live mesh population.

For example, given `old.snapshot` advertising `vendor/search` v1.2.0
with an optional `input.max_results`, and `new.snapshot` advertising
`vendor/new_tool` v1.0.0 plus `vendor/search` v1.3.0 (`input.filter`
added as optional, `input.max_results` made required):

```sh
$ net-mesh typegen diff --from old.snapshot --to new.snapshot
Added tools (1):
  - vendor/new_tool v1.0.0

Schema changes (1):
  vendor/search v1.2.0 → v1.3.0
    - version: 1.2.0 → 1.3.0
    - input.filter: added (optional)
    - input.max_results: optional → required          [BREAKING]

1 changed tool(s), 1 marked BREAKING.
```

*(Transcript `source-established, not executed` — derived from the
renderer rather than captured from a live run: `typegen/diff.rs`
`changes_between` emits the `version` line first whenever versions
differ, `diff_objects` walks field names in `BTreeMap` order (so
`input.filter` precedes `input.max_results`), and `render_text`
produces the section headers, `[BREAKING]` flag and summary line.)*

`diff` emits the structured report under `--output json` / `yaml`. Pass
`--exit-code` to make `diff` exit non-zero (code **14**) when any BREAKING
change is detected — the report still prints, so it can gate a CI step:

```sh
$ net-mesh typegen diff --from committed.snapshot --to fresh.snapshot --exit-code
```

**What `[BREAKING]` means** (conservative — anything that could plausibly
break a caller): a tool removed, a required field added, an optional field
made required, a field's type changed, an enum value removed, a nullable
field made non-nullable, or an output field removed. Each removed tool
counts once toward the BREAKING total. An object's `additionalProperties`
is compared too: on the input side, admitting fewer extra keys is BREAKING
(`true` or absent → `false` or a typed schema, typed → `false`); on the
output side, admitting more is (a consumer generated with
`extra="forbid"` rejects them); a typed extra's value type changing is
BREAKING either way. Enum *widening* and
required→optional are listed but not flagged.

**Depth caveat:** inline nested objects are compared recursively (a change
inside them surfaces with a dotted path, e.g. `input.address.zip`). What stays
shallow is structure *behind a `$ref`* (compared by `ref:Name`, since the diff
doesn't expand `$defs`) and the element type of an *array of objects* — a
change there isn't surfaced. Bump the tool `version` when evolving a `$def` or
array element so the change is visible.

`diff` does not resolve references, so a schema that generation refuses
for its `$ref` (to a definition it does not carry, into a definition's
subschema, or a malformed pointer) is still compared structurally: an edit
elsewhere in it, or reordered keys, is not reported as a coarse BREAKING
"schema changed". Such a ref compares by its raw text.

---

## 5. Schema coverage

Supported (common subset): primitives + null, arrays, tuples
(`prefixItems`), objects (`properties` / `required` / `additionalProperties`),
`enum`, `const`, `oneOf` / `anyOf` (unions), `allOf` (TS: `A & B`
wherever it appears; Python: a class when every member is an inline
object or a `$ref` to a model — the refs become its bases and the inline
objects' properties its fields; see below for the rest), local
`$ref` to `$defs`, `nullable: true` (OpenAPI dialect), and doc strings
from `description` / `title`.

Keywords beside a composition are combined with it, not dropped: an
object's own `properties` / `required` next to an `allOf`, a `$ref` with
sibling keywords (draft 2020-12), or `oneOf` together with `allOf` all
render as the intersection of every constraint. A bare `type: object`
beside a composition adds nothing and is omitted.

A `required` name no `properties` entry declares is still required: in
an `allOf` class it re-declares the field a `$ref` member declares (with
that member's type), and otherwise it is a required field of unknown type
(TS `unknown`, Python `Any`; the `additionalProperties` type when that is
a schema). A property two inline `allOf` members declare differently
must satisfy both (TS `A & B`; Python narrows as below).

Python has no intersection type, so an intersection that is not all
models is narrowed. A primitive `type` beside a `$ref`, `enum`, `const`
or union is implied by it and dropped (`{"type":"string","$ref":…}` →
the referenced type). An object beside a union is distributed over it
(OpenAPI's `properties` + `oneOf`: `O & (A | B)` → `(O & A) | (O & B)`),
each branch a class with both sides' fields. Any other intersection is
`Any`. TypeScript renders every intersection as `A & B`.

`additionalProperties` is treated strictly: **absent** means "no extra
properties in the generated type" (most tool schemas omit the keyword
without intending an open object); only an explicit `true` / typed schema
opens it (TS index signature, Python `ConfigDict(extra="allow")`), and
`false` closes it. The exception is an object that declares no
properties (a bare `type: object`, a `oneOf` branch with only
`required`): with `additionalProperties` absent it is open, since a type
with no keys would make a Python model discard every key it is given.

`enum` / `const` members that Python's `Literal` cannot hold become their
base type in Python: a float → `float`, an array → `list[Any]`, an object
→ `dict[str, Any]` (unioned with a `Literal` of the remaining members).

A local `$ref` is a JSON Pointer: `#/$defs/a~1b` names the definition
`a/b` (`~1` is `/`, `~0` is `~`, and percent-escapes are decoded). A
reference to a definition the schema does not carry, or into a
definition's subschema, is an unsupported construct.

Out of scope: external `$ref` URIs, `not`,
`if`/`then`/`else`, `dependentSchemas` / `dependentRequired`,
`unevaluatedProperties`. Live snapshot/generation rejects unsupported schemas
or a missing input schema after hydration before writing output. Offline
generation retains legacy warning-and-skip behavior for incomplete or
unsupported saved descriptors. A tool with no `output_schema` still
generates — its response type is `unknown` (TS) / `Any` (Python).

---

## 6. Editing generated code

Don't. Regenerate instead; commit the snapshot so regeneration is
reproducible.

Each generated module carries an "Auto-generated … Do not edit by hand"
header — TS `tools/<base>.ts` and `index.ts`, Python `<base>/models.py`
(a module docstring) and the package-root `__init__.py`. The auxiliary
files carry **no** header — TS `meta.json`, Python `_meta.json`,
`<base>/models.pyi`, `<base>/call.py`, and the per-tool
`<base>/__init__.py` — but they are generated all the same: regenerate
rather than hand-editing them.

---

## 7. Downstream type-checks

The generated output is verified to actually type-check, not just to be
emitted:

- `tests/typegen_downstream_ts.rs` generates a project and runs
  `tsc --noEmit` under `strict`.
- `tests/typegen_downstream_python.rs` syntax-checks every generated file and
  runs `mypy --strict` (with the Pydantic plugin) against a consumer.

Both **skip cleanly** when the toolchain is absent (no `tsc`, or no
`mypy` / `pydantic`), so `cargo test` still passes on a bare machine. CI's
`cli-tests` job installs them (`npm i -g typescript`, `pip install mypy
pydantic`) so the checks run there. To run them locally, install the same
toolchains; set `TYPEGEN_TSC` to point at a specific `tsc` if it isn't on
`PATH`.

## 8. Not yet wired

- **Streaming-tool call helpers** — `ToolDescriptor::streaming` is captured
  in the metadata, but the helpers are currently the unary shape.
- **Go / other languages**, custom templates, and per-language packaging are
  out of scope (see `TYPEGEN_CLI_PLAN.md`).
