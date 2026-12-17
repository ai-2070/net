# nRPC service return types — plan

**Status: design decisions agreed (2026-12-18); no phase is authorized for
build yet.** Phases 7–9 (type generation, optional validation, selecting by
contract) were added the same day. Written at `master` `c8b113c08`. Paths are relative to
`net/crates/net/` unless they start with `docs/` or `go/`.

## The gap

A peer that discovers an nRPC service learns that it exists and nothing about
what it returns.

- Registering a service, typed or not, adds one tag to the node's capability
  set: `nrpc:<service>`. No request or response schema travels with it.
- "Typed" in `serve_rpc_typed` (`sdk/src/mesh_rpc.rs:387`) is a compile-time
  contract. Caller and provider share struct definitions and agree on a codec.
  A peer that finds `nrpc:summarize` cannot tell that it returns
  `{ summary: String }`.
- Tools are different. A `ToolCapability`
  (`src/adapter/net/behavior/capability.rs:482`) carries optional
  `input_schema` and `output_schema`, JSON Schema as strings.

So a service has to be registered as a tool to be self-describing, and that
brings the rest of the tool surface with it (the `ai-tool:` tag, the tool
registry, agent-facing listing).

## Goal

- A service may declare what it returns, and optionally what it takes. A peer
  that discovers the service can read the declaration.
- It is opt-in per service. A service that declares nothing announces exactly
  the bytes it announces today.
- By default it is a description, not a check: nothing validates a request or
  a reply against it at runtime. Validation is a separate switch (phase 8).
- A caller can ask for providers on a given contract, and generate types from
  what it discovers.

## What the code already gives us

- **A reserved slot in the parts format.** A service's entry body is
  `ServiceBody {}` (`src/adapter/net/behavior/capability_entry.rs:222`),
  documented as "an object reserved for per-service fields; today it is `{}`,
  and unknown fields are ignored". No decoder in the tree denies unknown
  fields.
- **A precedent in the whole-set format.** Tool schemas ride
  `CapabilitySet::metadata` under `tool::<id>::input_schema` and
  `tool::<id>::output_schema`, because JSON cannot round-trip through a tag
  (`capability.rs:502-516`).
- **Schema derivation.** `sdk/src/tool.rs:204` (`metadata_for`) derives both
  schemas from `schemars::JsonSchema` types. `schemars` is pulled in only by
  the SDK's `tool` feature.
- **A fallback for large schemas.** `tool.metadata.fetch` serves a full
  descriptor on request, for schemas too large for the announcement.
- **Type generation.** `net-mesh typegen` already turns tool schemas into
  TypeScript and Python types (`cli/src/commands/typegen/`,
  `docs/internal/plans/TYPEGEN_CLI_PLAN.md`).
- **Selection by tag.** Provider filters (`net-where`, the `Predicate` type in
  `src/adapter/net/behavior/predicate.rs`) match on tags by presence and exact
  value. Anything announced as a tag is selectable with no new matching code.
- **No validator yet.** No JSON Schema validator is a dependency of any crate
  in the workspace.

## Decisions

Agreed by the owner on 2026-12-18.

1. **Format.** JSON Schema (draft 2020-12) as a string, the same as tools, so
   one reader handles both.
2. **Request schema too.** The optional request schema is added alongside the
   return schema. It is the same mechanism and costs almost nothing extra.
3. **Streaming.** For a streaming service the schema describes one item, not
   the whole stream.
4. **Codec.** The codec name is announced too. A JSON Schema describes the
   JSON form of a value, so a caller needs to know when the service speaks
   postcard or raw bytes instead.
5. **Type generation.** `net-mesh typegen` covers described services as well
   as tools (phase 7).
6. **Runtime validation is optional and off by default** (phase 8). It sits
   behind a Cargo feature, applies to the JSON codec only, and is switched on
   separately for each side and direction.
7. **Selecting providers is by exact match only** (phase 9). A service may
   declare a contract version, which is the main selector. A fingerprint of
   its schemas is announced as well. Working out whether two different
   schemas are compatible is out of scope.

## Phases

Each phase opens on its own sign-off.

### 1. Wire

- Add optional `output_schema`, `input_schema` and `codec` to `ServiceBody`.
  Each is omitted from the encoding when unset.
- Add the two selector fields now, although phase 9 is what uses them, so the
  wire format changes once:
  - `contract`: a version string the provider chooses, such as `2`.
  - a fingerprint of the declared schemas and codec, computed by the
    provider.
- Both selectors must also be readable as tags, since tags are what provider
  filters match. Settle their tag form, and count them against the per-origin
  tag budget (`MAX_CAPABILITY_TAGS`), where a service costs one tag today.
- Define the canonical form the fingerprint is taken over, so two nodes given
  the same schema text agree on it.
- Mirror them in the whole-set format as metadata keys:
  `nrpc::<service>::output_schema`, `::input_schema`, `::codec`.
- Prove two things before anything else is built:
  - an undeclared service's entry bytes, and therefore its signature input,
    do not change;
  - a receiver from before this change ignores the new fields and still
    derives `nrpc:<service>`.
- Settle the size rule (see Risks) and what a leaf with a small entry budget
  sees.

### 2. Core

- Let the local service registry (`LocalServiceRegistry`, held as
  `rpc_local_services` in `src/adapter/net/mesh.rs`) hold a descriptor per
  service.
- Emit it on both announcement paths, and for org-scoped (private) services,
  which announce `service` entries only.
- Rebuild it on receive: `union_of` (`capability_entry.rs:964`) restores the
  tag today and would restore the metadata keys too, so both formats read the
  same.
- Refuse an oversized schema at serve time with a typed error.

### 3. Rust SDK

- Add a described form of each typed serve call that takes explicit schema
  strings. No new dependency.
- Behind the `tool` feature, add a helper that derives the schemas from
  `JsonSchema` types, as `metadata_for` does for tools.
- Per the repo rule, this lands in `net-mesh-sdk` first and the bindings
  forward to it.

### 4. Read side

- Add a lookup that returns a discovered service's descriptor, for one node
  and across all providers of the service.
- Surface it in `net-cli` capability output.

### 5. Bindings

- Expose declaring and reading in TypeScript, Python and Go.
- Add shared golden vectors under `tests/cross_lang_*`, so all four languages
  agree on the bytes.
- Any change to an `extern "C"` signature updates the headers and the Go ABI
  tests in the same commit.

### 6. Docs

- Update the capability and nRPC pages under `web/src/content/docs/`, and the
  `net-event-bus` skill.
- State plainly that a schema is the provider's claim.

### 7. Type generation

Needs phase 4.

- Feed described services to `net-mesh typegen` beside tools, in the live and
  snapshot paths, for TypeScript and Python.
- Generate the call helper for the service's codec, and for streaming
  services a helper whose item type is the declared schema.
- Include a service's contract version in the snapshot, so `typegen diff`
  reports a change of contract.

### 8. Optional runtime validation

Needs phase 3.

- Behind a Cargo feature, so nobody who leaves it off pays for the validator
  dependency. Choosing that dependency is part of this phase.
- JSON codec only. Asking for validation on another codec is refused when the
  service is registered, not ignored.
- Four independent switches: a provider may check requests and its own
  replies; a caller may check replies, and its own requests before sending.
- Compile the schema once per service, not per call.
- A failure is a typed error that says which side and which direction failed.
  A provider's reply that fails its own schema is reported as a provider
  fault, never passed to the caller as a success.
- The bindings forward to the Rust SDK's validation and do not add
  validators of their own.

### 9. Selecting providers by contract

Needs phases 1 and 4.

- Let a caller ask for providers of a service on a given contract version, or
  with a given schema fingerprint, through the existing provider filters.
- Exact match only.
- A caller that names no contract selects as it does today.
- When no provider matches, say so distinctly from "nobody serves this".

## Tests

- Round-trip through both announcement formats, and through a real two-node
  discovery.
- Interop with a peer that predates the fields, in both directions.
- An undeclared service's announcement is byte-identical before and after.
- An oversized schema is refused at serve time, not dropped silently.
- Providers of one service that disagree on the schema are reported as they
  are, per provider, never merged.
- An org-scoped service's schema reaches only the audience that can already
  see the service.
- Type generation: generated code for a described service passes the same
  `tsc` and `mypy` checks the tool output does.
- Validation: each of the four switches is exercised alone; with the feature
  off, nothing is validated and the validator is not compiled in.
- Selection: during a simulated rolling upgrade a caller pinned to one
  contract never reaches a provider on another.
- The same schema text yields the same fingerprint in all four languages.

## Risks

- **Announcement size.** There is no schema size limit today, only entry and
  origin budgets: 1 MiB per entry on a native node, 256 KiB on a browser
  leaf, 16 KiB on an ESP32 leaf (`wire/src/cap_part/receiver.rs`), and 8 MiB
  per origin. A whole-set announcement must still fit one packet. Phase 1 has
  to pick a limit and say what happens above it; the tool path's answer is
  `tool.metadata.fetch`.
- **Small leaves.** A leaf that cannot hold a described entry must still learn
  that the service exists. That may mean sending the schema as a separate
  entry from the service itself.
- **Trust.** A schema is unauthenticated beyond the provider's signature on
  its own announcement. Callers still validate what they receive.
- **Drift.** A declared schema can disagree with the handler. The derived
  helper in phase 3 avoids that for Rust; hand-written schemas cannot be
  checked.

- **Fingerprints across languages.** Rust and Python derive different schema
  text for the same type, so their fingerprints differ even when the types
  agree. The contract version exists for that case, and the docs must say to
  use it when providers are written in more than one language.
- **Validation cost.** Checking every call costs CPU on the call path. It has
  to be measured before it is recommended for a hot service.
- **A second source of truth.** Typed Rust handlers already reject a request
  that does not decode. Validation mainly helps dynamic-language handlers and
  callers that hold no types, and the docs should say so.

## Not in this plan

- Deciding whether two different schemas are compatible.
- Validation for codecs other than JSON.
- Rust type generation. Rust callers share types at compile time.

## Status

- Design decisions 1–7: agreed 2026-12-18.
- Phases 1–9: not started. Each still opens on its own sign-off.
