# nRPC service return types — plan

**Status: design decisions agreed (2026-12-18); no phase is authorized for
build yet.** Written at `master` `c8b113c08`. Paths are relative to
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
- It is a description, not a check. Nothing validates a request or a reply
  against it at runtime.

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
- **Consumers.** `net-mesh typegen` already turns tool schemas into TypeScript
  and Python types (`docs/internal/plans/TYPEGEN_CLI_PLAN.md`).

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

## Phases

Each phase opens on its own sign-off.

### 1. Wire

- Add optional `output_schema`, `input_schema` and `codec` to `ServiceBody`.
  Each is omitted from the encoding when unset.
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

## Not in this plan

- Runtime validation of requests or replies.
- Selecting providers by schema (`net-where:` predicates on return type).
- `net-mesh typegen` for described services. It follows naturally once the
  read side exists, and is its own piece of work.

## Status

- Design decisions: agreed 2026-12-18.
- Phases 1–6: not started. Each still opens on its own sign-off.
