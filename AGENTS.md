# AGENTS.md

Guidance for AI agents working in this repository. Only non-obvious, hard-won knowledge is recorded here — read the code for the rest.

## What this repo is

**Net** (`net-mesh`): a latency-first encrypted mesh network protocol ("Network Event Transport"). Every node is an equal peer on a flat topology; the mesh propagates state, not connections. Flagship use case: capability federation (discovery, typed RPC, durable logs, artifact transfer across a trusted mesh).

The repository is **polyglot with one Rust core**:

- `net/crates/net/` — the Rust workspace root (the actual implementation). **All cargo commands run from here.** The root crate publishes as `net-mesh` on crates.io but its lib name stays `net` so internal `use net::...` paths work.
- `net/crates/net/sdk/` — `net-mesh-sdk`, the Rust SDK (imports as `net_sdk`).
- `net/crates/net/sdk-ts/` — TypeScript SDK (pure-TS mirror, tested with vitest).
- `net/crates/net/sdk-py/` — Python SDK (`net_sdk` package, pytest).
- `net/crates/net/bindings/` — FFI shims: `go/*-ffi` (7 rlibs + `net-ffi` cdylib), `node/` (napi), `python/` (pyo3/maturin).
- `net/crates/net/cli/` — `net-cli` binary (no lib target). `net/crates/net/deck/` — `net-deck` TUI. `net/crates/net/adapters/mcp/` — MCP bridge. `net/crates/net/payments/` — x402 payments. `net/crates/net/aggregator-daemon/`. `net/crates/net/adapters/serverless/` — `net-mesh-serverless`, the serverless forward (`net-forward`).
- `net/crates/net/sdk-serverless/` — `@net-mesh/serverless`, the npm package that functions use to talk to the forward (vitest; `contract_v1.json` of the forward's tests holds both to the same bytes).
- `go/` — Go bindings (cgo against a single Rust cdylib). Module `github.com/ai-2070/net/go`, Go 1.26.
- `web/` — Next.js docs/marketing site (docs content lives in `web/src/content/docs/`).
- `docs/` — design docs (`docs/internal/` plans/audits, `docs/misc/`). Crate-level design docs in `net/crates/net/docs/` (BEHAVIOR.md, SENSING.md, ORGANIZATIONS.md, TRANSPORT.md, etc.).

## CodeGraph

This project has a CodeGraph knowledge graph index (`.codegraph/`). CodeGraph is a tree-sitter-parsed database of every symbol, edge, and file. Reads are sub-millisecond and return structural information grep cannot.

### Access paths

Two surfaces, one engine:

- **MCP tool** — a harness wired to the codegraph MCP server (`codegraph serve --mcp`) exposes `codegraph_explore`; OMP registers it as `mcp__codegraph_explore` (route `xd://mcp__codegraph_explore`). Prefer it for the explore/trace question — identical output to the CLI with no shell round-trip. Only `explore` is exposed by default; `CODEGRAPH_MCP_TOOLS=explore,node,callers,callees,impact,search,status,files` widens the set.
- **CLI** — always available, and the only way to reach the rest of the table below.

### CLI usage reference

Verified against the installed CLI (`codegraph --help`); there is no `search`, `trace`, or `affected <symbol>` subcommand.

| Question | Command |
|---|---|
| "Find a symbol by name" | `codegraph query <name>` (`-k <kind>`, `-l <limit>`, `-j`) |
| "Show a symbol's source + call trail" | `codegraph node <name>` (`-f <file>` to disambiguate) |
| "Read a file with line numbers + dependents" | `codegraph node -f <file>` (`--offset`, `--limit`, `--symbols-only`) |
| "Find callers of a function" | `codegraph callers <symbol>` |
| "Find callees a function calls" | `codegraph callees <symbol>` |
| "Explore an area / trace flow" | `codegraph explore <query...>` (`--max-files`) |
| "Impact analysis for symbol Z" | `codegraph impact <symbol>` (`-d <depth>`) |
| "Which tests do these changed files affect?" | `codegraph affected <files...>` (`--stdin`, `-d`, `-f <glob>`) |
| "What files exist under path/" | `codegraph files --filter <dir>` (`--pattern <glob>`, `--format tree\|flat\|grouped`) |
| "Build context for a task" | `codegraph context <task...>` |
| "Is the index healthy?" | `codegraph status` |
| "Pick up changes since last index" | `codegraph sync` |
| "Indexing is blocked by a stale lock" | `codegraph unlock` |

### Rules of thumb

- **Structural question → codegraph; literal text → grep.** Definitions, callers, callees, flows, "where is X", pre-edit surveys are codegraph's. String constants, `ci.yml` pins, YAML/TOML keys, comments, and docs are grep's — codegraph indexes symbols, not prose, and is the wrong tool for them.
- **Trust codegraph for routine lookups** — it is a full AST parse, and re-grepping every result wastes context. Two exceptions where a grep cross-check IS required, because codegraph under-reports silently:
  - **Ambiguous names** (see the next bullet): `callers`/`impact` answer for ONE definition with no warning. Measured here: `codegraph callers reserve_island` returns **1** against ~30 real callsites, because four definitions share the name and `callers` has no `-f` flag. `node -f <file>` does report all four.
  - **Before acting on "no callers"** to delete, rename, or change a signature. An empty result is not evidence of absence.
- **Polyglot name collisions are the norm here**: one API exists as a Rust core fn, an FFI `net_mesh_*` shim, and Rust/TS/Python SDK methods, so `query` returns several definitions with the same name. Read the paths before picking one — `node -f <file>` disambiguates.
- **When tracing a flow**, use `mcp__codegraph_explore` (or `codegraph explore <query...>`) — one call returns relevant symbols' source plus call paths. `node <symbol>` gives the caller/callee trail for a single hop-by-hop walk.
- **Editing from codegraph output**: it returns line numbers but no `[file#TAG]` snapshot anchor, and the `edit` tool requires one. Explore to locate → `read` the named range for its anchor → edit. Codegraph's "do not re-read these files" instruction does not apply before an edit.
- **Staleness is the daemon's, not the CLI's.** With the daemon live, edits land in under a second — new symbols, shifted line numbers, and deletions all verified. With it stopped, results go stale **silently**: `status` still says "up to date" and `query` gives no warning. The daemon is spawned by the MCP server, so a CLI-only shell session may have none — run `codegraph sync` if results contradict a file you just edited.
- **Rebuilding requires stopping the daemon first.** `codegraph index` fails with `EPERM … database file is in use` while it holds `codegraph.db`. Stop it with `codegraph daemon` (interactive picker), then reindex — a full rebuild of this repo is ~6s.

### If `.codegraph/` doesn't exist

Run `codegraph init` — indexing runs by default. Add `-y` for non-interactive/CI bootstraps, and `codegraph index` to rebuild from scratch later.

## Essential commands

All Rust commands run from `net/crates/net/` (the workspace root).

```bash
cargo test --lib --features "$UNIT_FEATURES"   # unit surface — see the feature-flag trap below
cargo test --doc --features "$UNIT_FEATURES"   # doctests are a SEPARATE target; --lib does not run them

go test ./...          # from go/ — cgo must actually be enabled (see Bindings)
bun run check          # from web/ — docs links + releases sync + types + Biome lint
```

`TESTS.md` (repo root) is the guide to running tests without wasting time.
The short version, because this is where an implementation loop leaks the
most time:

- **Inner loop is `cargo check --lib`** (seconds, no linking), not a test run.
- **Then the narrowest selection that covers the change**: `cargo tf --test
  <binary>` / `cargo tf -E 'binary(a) + binary(b)'`, or `cargo tfl <module>`
  for in-source units. `tf` / `tfl` stop at the first failure and print only
  failures; `t` / `tl` run and report everything, for the end of the change.
- **Then one full family or the full unit suite, ONCE.** A warm full run is
  about a minute; re-running it to confirm a pass you already have is the
  most common way a loop doubles its own cost.
- **Never paste a `--features` list out of `ci.yml` into a local run.** Cargo
  fingerprints per feature set, so each new set is a full root-crate rebuild
  — more expensive than running every test you own. The four aliases exist so
  a session owns two fingerprints, both warm.
- Pick WHAT to run by CI family (`integration-*` jobs group binaries by
  surface). `codegraph affected` narrows only for leaf modules; for anything
  central it answers "almost everything", which is true and useless.

Measurements behind all of this (and behind the dev profile's
`debug = "line-tables-only"`) are in
`docs/internal/misc/PERF_AUDIT_2026_09_13_TEST_EXECUTION.md`.

### Pre-push checklist (Rust)

`cargo check` plus a `--lib` clippy is **not** a green branch — several CI lints only fire on targets those commands never build (that exact gap has let three different CI failures through in a single day: a cfg'd test that never compiled, a lint that fires only on the lib-test target, and a rustdoc link error). Before calling a branch ready:

```bash
cargo fmt --all -- --check      # on Windows: python ../../../.github/scripts/fmt.py --check
(cd leaf && cargo fmt -- --check)   # the leaf is its OWN workspace: the line above never reaches it
cargo check --workspace --all-targets

# Production code, strict (matches CI):
cargo clippy --all-features --lib --bins -- -D warnings
cargo clippy --lib --bins -- -D warnings
cargo clippy --no-default-features --lib --bins -- -D warnings

# All targets — the -A flags are CI's own; the test surface is allowed to panic:
cargo clippy --all-features --all-targets -- \
  -D warnings \
  -A clippy::unwrap_used -A clippy::expect_used \
  -A clippy::undocumented_unsafe_blocks \
  -A clippy::multiple_unsafe_ops_per_block

RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features

# Per-crate rustdoc. The bare `cargo doc` above documents the ROOT crate only,
# so a doc comment in any of these four is unchecked by it.
#
# The first three feature lists are ci.yml's "Documentation" job, verbatim —
# that job rustdocs the root plus net-cli, net-deck, net-aggregator-daemon,
# net-mesh-sdk, net-mesh-sdk-macros, net-rpc-ffi, net-org-ffi, net-mesh-mcp,
# net-mesh-serverless, net-mesh-wire and net-payments (eleven `-p` steps).
#
# `net-mesh-wire` is the tokio-free wire layer the core depends on, and it is
# NOT reachable from the root `cargo doc` above — the root documents only
# itself. A dangling intra-doc link in wire therefore reaches CI green-looking
# locally; that has happened (a `crate::adapter::...` link, where `crate` is
# `net_wire` and the core crate depends on wire, not the reverse, so no such
# path can ever resolve). CI pins `--features json`; match it.
#
# It does NOT document `net-python`, and nothing else in CI does
# either — so the last command has no CI counterpart to match and this local
# run is the only rustdoc gate the pyo3 binding has. Its feature list is
# maintained by hand from the `python-tests` job's `maturin develop` set, minus
# `extension-module`, which is a maturin link-mode feature and not a code
# surface. That set is NOT the widest net-python surface CI compiles: the
# `ffi-clippy` python matrix entry additionally compiles `dataforts`,
# `nat-traversal` and `port-mapping`, so neither list subsumes the other and
# both are hand-maintained. Keep it in step with that
# step if the build set changes.
RUSTDOCFLAGS="-D warnings" cargo doc -p net-mesh-sdk  --no-deps --features "full rtc-bootstrap validate"
RUSTDOCFLAGS="-D warnings" cargo doc -p net-payments  --no-deps --all-features
RUSTDOCFLAGS="-D warnings" cargo doc -p net-mesh-wire --no-deps --features json
RUSTDOCFLAGS="-D warnings" cargo doc -p net-python  --no-deps \
  --features net,cortex,compute,groups,meshdb,meshos,deck,aggregator,tool,consent,mcp,delegation,publish,a2a,payments,payments-http,org
```

That checklist compiles the workspace several times over with different feature sets, which is the workload [sccache](https://github.com/mozilla/sccache) is for — `export RUSTC_WRAPPER=sccache` **and** `export CARGO_INCREMENTAL=0` together (sccache does not cache incremental invocations, so setting only the first silently bypasses the cache). Opt-in per developer, from the shell only: a committed `rustc-wrapper` in `.cargo/config.toml` hard-fails the build for anyone without the binary. Full trade-offs in CONTRIBUTING.md.

CI also lints workspace members individually (`net-payments`, `sdk`, the ffi crates, `bindings/node`, `bindings/python`) with their own feature lists — run `cargo clippy -p <crate>` / `cargo doc -p <crate> --no-deps` for any member you touched, with the feature list from ci.yml. Doc comments on **public** items may not intra-doc-link private items (`rustdoc::private_intra_doc_links` is denied).

**`net-payments` must be documented `--all-features`, not `--features mesh`.** That is what ci.yml runs, and it is not interchangeable: under `mesh` alone, six intra-doc links in `facilitator/packs.rs` and `flow/signer.rs` point at items the narrower feature set does not compile, so they dangle and `-D warnings` fails on six pre-existing errors that have nothing to do with your change. The wide set is the gate; the narrow one is noise.

### The feature-flag trap (critical)

CI's unit-test job pins `UNIT_FEATURES` in `.github/workflows/ci.yml`:
`net redex redex-disk cortex netdb meshdb meshos dataforts nat-traversal port-mapping tool batched-ingress cli regex service-validation` (see the job for the current exact list).

- In-source `#[cfg(test)]` units behind features (`meshos`, `port-mapping`, `nat-traversal`, `meshdb`, `dataforts`, `cli`, …) **do not exist** unless those features are on. A bare `cargo test --lib` silently skips them.
- Deliberately excluded from that set: `redis`, `jetstream` (their integration suites need running services; the `integration-adapters` job starts Redis + NATS and runs both the in-source units and those suites) and `fixtures` (test/bench only; a `fixtures` gate would compile some witnesses to a silent 0-test no-op).
- When running a focused test, always pass the same broad feature set or you're testing nothing.

### nextest for focused runs

For one named test or one module, use nextest, not `cargo test`:

```bash
cargo nextest run --lib --features "$UNIT_FEATURES" --no-tests=fail --retries 0 \
  -E 'test(=adapter::net::mesh::org_routing_wiring_tests::the_exact_test)'
```

Why these exact flags (documented in CONTRIBUTING.md, learned from real CI incidents):

- `--no-tests=fail`: `cargo test -- <filter>` exits **0** when the filter matches nothing. A typo'd/renamed module is indistinguishable from a pass — this has already produced a green no-op CI job once.
- `--retries 0`: `.config/nextest.toml` grants 2 retries by default (absorbs transport-saturation flake noise in multi-node loopback-UDP suites). For mutation loops you want the first verdict, not best-of-three.
- `slow-timeout`/`terminate-after` in nextest.toml turn hung tests into named failures instead of eating the job's whole timeout.
- Security-critical suites (org/admission/nrpc-hijack binaries, see the overrides in `.config/nextest.toml`) get `retries = 0` even in CI: their regression signal is intermittent by construction, and a genuine flake is itself a defect.
- For a batch of RED/GREEN mutations, reuse one detached worktree and one target directory — compile is the slow part, not test execution.

### Other Rust test surfaces

- Integration tests: `net/crates/net/tests/*.rs` — CI pins each by name (`cargo test --test <file>`); a guard job fails if a `tests/*.rs` file isn't pinned, so new integration tests must be added to CI. `net-cli` and `net-aggregator-daemon` use auto-discovery (`cargo test -p <crate>`) instead.
- `net-mesh-mcp` tests need `--features fixture` (spawns a conformance server via `CARGO_BIN_EXE`).
- Loom model-checking: `tests/loom_models.rs`, run with `RUSTFLAGS="--cfg loom"`.
- Fuzzing: `net/crates/net/fuzz/` (nightly workflow).
- Golden-vector cross-language conformance: `tests/cross_lang_*/` (JSON fixtures shared by Rust, Go, TS, Python tests). If you change wire formats/tool schemas, these fixtures and their per-language tests must stay in lockstep — see `header_parity_test.go` and the `cross_lang_*` suites.

## Bindings: building and testing

- **Go** (`go/`): `go test ./...`. cgo must actually be on: with `CGO_ENABLED=0` (or no C toolchain — on Windows use an msys64/mingw gcc) the toolchain **silently skips** the cgo files, and both tests and typechecking are meaningless. The binding links the `net-ffi` cdylib — build it first (see the single-cdylib rule below).
- **Node** (`net/crates/net/bindings/node/`): `npm i`, then `npx napi build --platform` with the explicit `--no-default-features --features ...` list from ci.yml, then `npm run build:ts` and `npm test`.
- **Python** (`net/crates/net/bindings/python/`): venv + `maturin develop --no-default-features --features <list from ci.yml>`. Needs a real CPython on PATH (on Windows a missing one surfaces as `STATUS_DLL_NOT_FOUND`).

## Clippy discipline

Production code is held at `-D warnings` with `unwrap_used`/`expect_used` denied in some crates. The workspace root keeps panic-hygiene lints (`unwrap_used`, `expect_used`, `undocumented_unsafe_blocks`, `multiple_unsafe_ops_per_block`) at **warn**, not deny, because Cargo applies `[lints]` after CLI flags — a package-level deny can't be relaxed for tests, and there are ~5000 test unwraps. CI splits enforcement: strict on lib/bins, permissive on all-targets. Never "fix" this by blanket-allowing lints, and never "fix" test-target unwrap/expect warnings — the test surface is allowed to panic by design.

## Toolchain

- Rust pinned to **1.101.0** via `net/crates/net/rust-toolchain.toml` (components: clippy, rustfmt, llvm-tools-preview for cargo-llvm-cov).
- The declared minimum Rust version (`rust-version`) is that pin's minor, **1.101**: `[workspace.package]` in `net/crates/net/Cargo.toml`, inherited by every member with `rust-version.workspace = true` and written out in `leaf/Cargo.toml`. It equals the pin because the pin is the only compiler CI builds with. Moving the pin to a new minor means changing `rust-version`, the leaf's copy, and every `toolchain: "<number>"` in the workflows in the same commit; `.github/scripts/check-rust-version.py` fails CI otherwise.
- Go 1.26. Web: Node 24, TypeScript 6, Next.js (turbopack dev).
- `.cargo/config.toml` and `clippy.toml`/`rustfmt.toml` live in `net/crates/net/`.

## Architecture notes and gotchas

### Single cdylib rule (cgo)

The Go bindings link **one** cdylib: `bindings/go/net-ffi` builds `libnet`, aggregating the seven C-ABI rlib shims (`rpc-ffi`, `org-ffi`, `meshos-ffi`, `meshdb-ffi`, `compute-ffi`, `deck-ffi`, `mcp-ffi`). The root crate is `lib + staticlib`, **not** `cdylib` — two cdylibs both exporting `net::ffi` caused a real Go CI hang (link order unifies duplicate functions but not `static`s; `parking_lot_core`'s parked-thread registry was one). Don't add another cdylib exporting `net::ffi`.

Header files: `net/crates/net/include/*.h` (C ABI) mirrored as `go/net.h`, `go/net_cortex.h`. The Go side has `abi_stability_*_test.go` guarding the ABI contract — changing any `extern "C"` signature or `NET_*` constant touches Rust, headers, and Go in the same commit, and the FFI crates' rustdoc documents against it (CI builds rustdoc for all workspace members with `RUSTDOCFLAGS: -D warnings`).

### Routing-plane witnesses

`net/crates/net/src/adapter/net/org_routing_wiring_tests.rs` (included from `mesh.rs`) is a named CI gate: CI asserts a **minimum count** (`MIN=93` at `ci.yml:250`; read the workflow, the floor rises with each routing slice) of tests matching `org_routing_wiring_tests` and pins specific test names that carry security properties. Three sibling floors work the same way: `behavior::org_routing::` (`MIN=24`), `behavior::org_routing_registry::` / routing state (`REG_MIN=62` / `STATE_MIN=41`), and the org gate/mesh pair (`GATE_MIN=60` / `MESH_MIN=67`). These tests are `#[cfg(test)]`, not `feature = "fixtures"`. If you remove/rename witnesses intentionally, lower the MIN and update REQUIRED names in `ci.yml` in the same commit — the gate exists so coverage loss is loud, not vacuous.

### Test-filter silent-skip hazard

`cargo test -- <filter>` exiting 0 on zero matches has bitten this repo twice (a green no-op CI job; a renamed module silently dropped from the Windows job). Always use `--no-tests=fail` with nextest or verify match counts.

### Platform-gated code

Only one CI job runs on Windows (`windows-security-tests`). All `#[cfg(windows)]` assertions (DACL validation on the org authority directory, `warn_secret_permissions` as the 0600 substitute, case-insensitive-NTFS guards in `cli/tests/org_grant.rs`) are dead code on ubuntu. Security-relevant modules live both under `adapter::net::behavior::org` (a prefix) and one level up at `adapter::net::org_admission_gate` — both surfaces must be named in filters; prefix filters alone have silently excluded the latter.

The reverse holds on a Windows workstation: no local command compiles `#[cfg(unix)]` code. Widen the cfg gate temporarily to compile-check it, or lean on CI.

### MCP adapter boundary

`net-mesh-mcp` rides only on the public `net-mesh-sdk` surface; `adapters/mcp/tests/dependency_boundary.rs` fails if it reaches past the SDK.

### New binding surface lands in `net-mesh-sdk` first

The Python (`bindings/python`) and Node (`bindings/node`) bindings wrap the core `MeshNode` directly, not `net_sdk::Mesh`. Every user-facing behaviour is therefore implemented once per binding, and the SDKs drift. The incident: both bindings exposed per-stream inbound receive with the authenticated sender (Node `onStreamData`, Python `open_stream_inbox`) while the Rust SDK had neither, so Rust users had to reach through `mesh.node()` (`docs/internal/plans/RUST_SDK_GAPS_PLAN.md` R1).

The rule: a new user-facing mesh capability is added to `net-mesh-sdk` first, and the binding forwards to it. If a binding has to go straight to core (an FFI-specific shape such as a GIL-safe pull queue), add the SDK equivalent in the same change, or say in the PR why the SDK shouldn't have one. Moving the existing bindings onto `net_sdk::Mesh` is a separate, deferred decision (same plan, R2), not something this rule asks for.

## CI layout

- `.github/workflows/ci.yml` — the main suite (Rust unit/integration/FFI/CLI/MCP/Windows-security, fmt, doc, Go, Python, skill examples). Path-filtered: only `net/**`, `go/**`, skill example paths, and the checker scripts trigger it.
- `coverage.yml` (information-only), `nightly-fuzz.yml`, `panic-probe-witness.yml`, `natsim.yml` (network simulator), `web.yml`, `skills.yml`, plus many release workflows (crates.io, npm, PyPI, binaries).
- CI comments are unusually detailed and encode incident history — read them before changing job wiring; they explain why each pin exists.
- `ci.yml` is the source of truth for every feature list and command in this file; the lists drift — when in doubt, read the workflow, not this file.

## Conventions

- Branch from `master`, PRs against `master`. Every CI job must be green. CLA required before first merge (bot comments on the PR).
- Dual license MIT OR Apache-2.0; new files should carry both license headers where existing files do.
- Published names vs. source names differ: crates.io `net-mesh*` / npm `@net-mesh/*` / PyPI `net-mesh-sdk`, but imports are `net_sdk` (Python), `@net-mesh/sdk` (TS), lib name `net` (Rust).
- Release notes live in `net/crates/net/docs/releases/` with Cyberpunk-themed codenames and are **mirrored** to `web/src/content/docs/releases/` — sync with `bun run sync:releases` from `web/` (`bun run check:releases` gates CI). `docs/releases/RELEASE_STEPS.md` describes the process.
- Security issues: report privately to makerseven7@gmail.com (see CONTRIBUTING.md), never via public issue.

## Where to look

- Design docs: `net/crates/net/docs/*.md` (behavior, capabilities, channels, transport, subnets, storage/cortex, organizations, identity).
- Internal plans/audits: `docs/internal/` (plans, reviews, performance, audits).
- Skill examples that CI actually executes: `.claude/skills/net-event-bus/examples/` (guarded by ci.yml paths — editing them re-runs the jobs that hold the maturin wheel and libnet cdylib).
