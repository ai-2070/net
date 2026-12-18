# nRPC service return types — plan

**Status: being built (2026-12-18).** The design decisions were agreed and
the build authorized the same day. The Status section at the end says which
phases have landed. Written at `master` `c8b113c08`. Paths are relative to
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

### 1. Wire — landed

What was built differs from the first draft in one way, for the reason the
Risks section anticipated: the schemas do not ride the service's own entry.

- **Selectors ride the service entry.** `ServiceBody` gains two optional
  fields, `contract` and `fingerprint`, omitted when unset. An undeclared
  service's body is still `{}`.
- **Selectors are also tags**, which is what provider filters match:
  `nrpc-contract:<service>=<contract>` and
  `nrpc-schema:<service>=<fingerprint>`. In the whole-set format they are
  carried as tags; in the parts format the receiver derives them from the
  entry. Each is charged to the per-origin tag budget.
- **Schemas and the codec are metadata**, as a tool's schemas are:
  `nrpc::<service>::output_schema`, `::input_schema`, `::codec`. In the parts
  format each is an existing `meta` entry, so no new entry kind was needed.
- **Why split them.** A receiver skips an entry larger than it can hold: an
  ESP32 leaf holds 16 KiB. With the schema inside the service entry, such a
  leaf would lose the service itself. Apart, it skips the schema and still
  learns the service and its contract.
- **The cost of the split** is that a service and its schemas can arrive at
  different moments. `AnnouncedService::fingerprint_matches` tells a reader
  whether what it holds is whole.
- **Limits.** A schema is at most 64 KiB of JSON text and must parse as a
  JSON Schema (an object or a boolean). A contract is 1–64 of `a-z`, `0-9`,
  `.`, `_`, `-`. Anything else is refused when declared.
- **Fingerprint.** 128 bits of BLAKE3 over the canonical JSON of the declared
  schemas and codec, so whitespace and key order in the schema text do not
  move it. The contract is not part of it.
- **Proved.** An undeclared service's entry bytes are unchanged; a receiver
  from before the fields ignores them and still derives `nrpc:<service>`; the
  set-to-entries-to-set round trip is the identity for described services.
- **Code.** `src/adapter/net/behavior/service_descriptor.rs`,
  `src/adapter/net/behavior/capability_entry.rs`. Shared vectors:
  `tests/cross_lang_capability/service_descriptor.json`.

### 2. Core — landed

- **A descriptor registry beside the service registry**
  (`src/adapter/net/service_descriptions.rs`). The service registry still
  decides which names are announced and to whom; the new one only says what a
  name declares. A descriptor reaches an announcement only for a name the
  service registry reports as public.
- **`MeshNode::describe_service(service, descriptor)`** returns a
  `ServiceDescription`; dropping it withdraws the descriptor. Describing and
  serving are independent, so it works with every serve variant, and either
  may come first.
- **Both announcement formats** emit it, from the one place the public set is
  built (`augment_public_caps`), and the self-index carries it too.
- **Refusals are typed and happen when declared.** A malformed or oversized
  descriptor, a second descriptor for one service, and a descriptor that
  would make the node's announcement unsendable (a node announcing whole sets
  must fit one packet) are each refused, and nothing is kept. Served after
  being described, the registration makes the same check and fails.
- **Org-scoped (private) services are not described in this plan.** Found
  while building phase 1: a member accepts an org-scoped `service` entry only
  when its body is exactly `{}` (`src/adapter/net/capability_parts_org.rs`),
  so a described private service would disappear for every member on a
  current release. Describing them needs its own change to the scoped record,
  with a version step. A descriptor declared for a private service is kept
  but never sent, and anything a caller's baseline says about a private
  service's descriptor is removed from the plaintext set, as its `nrpc:` tag
  is.

### 3. Rust SDK — landed

`sdk/src/service_descriptor.rs`.

- **`Mesh::describe_service`** forwards to the core.
- **`Mesh::serve_described(service, descriptor, serve)`** describes a service
  and then serves it with any `serve_rpc*` call, so every serve variant can
  be described, raw-byte ones included. If serving fails, the description is
  withdrawn.
- **`serve_rpc_typed_described`**, and the streaming, client-stream and duplex
  forms, also set the description's codec to the handler's. A description
  that names another codec is refused.
- **`DescribedServeHandle`** stops the service and withdraws the description
  together; `into_parts` ends them separately.
- **`service_descriptor_for::<Req, Resp>()`**, behind the `tool` feature,
  derives both schemas from `JsonSchema` types.
- No new dependency. Per the repo rule, the bindings forward to this.

### 4. Read side — landed

- **`service_descriptor(node, service)`** returns what one provider announces
  about a service, or nothing when it does not announce the service.
- **`service_descriptors(service)`** returns every provider's description, by
  node id. Providers that disagree are reported as they are, never merged.
- **`node_services(node)`** lists every service a node announces with what
  each declares.
- All three are on `MeshNode` and forwarded by the SDK's `Mesh`.
- **A codec no provider could declare is not reported.** The codec is a
  metadata value, so a node that skips its own validation can announce any
  text there. A reader drops it; the fingerprint then no longer matches, so
  the description reads as not whole and nothing is built from it.
- **CLI.** `net-mesh cap show` and `cap nodes` gain a `services` list: each
  service with its contract and schema fingerprint. The field is omitted for
  a node that announces no service, so existing output is unchanged. Schemas
  are not shown there, because the snapshot those commands read holds tags
  only; phase 7 reads them.

### 5. Bindings — landed

- **TypeScript** (`@net-mesh/core/mesh_rpc`): `describeService`,
  `serviceDescriptor`, `serviceDescriptors`, `nodeServices` on `TypedMeshRpc`,
  and `serviceSchemaFingerprint`.
- **Python** (`net`): `describe_service`, `service_descriptor`,
  `service_descriptors`, `node_services` on the sync and async `MeshRpc` and
  their typed wrappers, and `service_schema_fingerprint`.
- **Go and C**: seven additive `net_rpc_*` functions carrying descriptions as
  JSON, wrapped in Go as `DescribeService`, `ServiceDescriptor`,
  `ServiceDescriptors`, `NodeServices` and `ServiceSchemaFingerprint`. No
  existing signature changed, so `NET_RPC_ABI_VERSION` stays `0x0004`; the
  header, both export baselines and the C surface record moved in the same
  commit.
- Every binding returns what a provider announced with a `whole` flag: whether
  the announced fingerprint matches the schemas and codec held. It is false
  while a schema has not arrived yet.
- In the TypeScript and Python typed wrappers, describing a service declares
  the `json` codec unless the caller names another, since those wrappers only
  speak JSON.
- **Shared vectors**: `tests/cross_lang_capability/service_descriptor.json`
  is read by the Rust, TypeScript, Python and Go tests, so all four produce
  the same fingerprints.
- **Leaf**: the small-device receiver derives the two selector tags from a
  service entry's body, as the core does, and refuses the bodies the core
  refuses.
- Not done: a declare helper that derives the schema from a type in
  TypeScript or Python. A caller passes the schema text.

### 6. Docs — landed

- **nRPC guide** (`web/src/content/docs/guides/nrpc.md`): a "Describing a
  service" section with declare and read examples in all four languages, the
  limits, the fingerprint, and what a description does not do.
- **Discovery guide**: a pointer from "discover and invoke" to that section.
- **Reference** (`capability-schema.md`): the two tag prefixes and the three
  metadata keys.
- **Crate doc** (`net/crates/net/docs/BEHAVIOR.md`): how a description rides
  the entry format.
- **Skill** (`net-event-bus/nrpc.md`): the same surface, per binding, C
  included.
- **Capability record**: a new operation row. Rust, TypeScript, Python and Go
  are `supported`; C is `partial`, because no C program CI runs calls it yet.
- Every page says a schema is the provider's claim.
- Phases 7 to 9 add their own paragraphs to these pages as they land.

### 7. Type generation — landed

- **Selection.** `net-mesh typegen generate` and `snapshot` take
  `--service <NAME>` (exact, repeatable) and `--all-services`. Services are
  opt-in: a run that names none writes exactly what it wrote before. Service
  flags without `--tag` / `--tool` select the services alone; `--all-tools`
  adds every tool.
- **Live.** Descriptions are read from the capability index, with no call to
  the provider. A named service is awaited for up to five seconds and must be
  whole (its fingerprint matches what is held). Providers that describe one
  service differently fail the run.
- **Snapshot.** Services are stored under a `services` key with contract,
  codec, schemas and fingerprint. The key is absent when none was captured,
  so the format version stays 1 and older snapshots still read.
- **Output.** TypeScript: `services/<name>.ts` with the types, a `Meta` const
  of what the provider declared, and `call<Name>(rpc, request)` over any
  object with `callService`. Python: a package with Pydantic models, the
  declared values as constants, and a blocking and an awaitable helper.
- **Diff.** Services are compared by name. A change of contract is reported
  and is not breaking; a change of codec and a service no longer described
  are.
- **A description is a peer's text on its way into source code.** Two
  guards, found necessary in review: a record is refused unless its name is
  printable and its codec, contract and fingerprint are ones a provider could
  declare; and the renderers keep whatever they are given inside the comment
  or string literal it was written into. Before this a codec or a service
  name with a line break in it could put a line of its own into generated
  TypeScript.
- A request schema is optional, so a service that describes only its reply
  generates a request type of `unknown` / `Any`.
- A helper is generated only for a JSON service. For another codec the types
  are generated without one.
- Not done: a streaming helper. A description does not say whether a service
  is unary or streaming, so the helper is the unary call and the response
  type is one item. Announcing the call shape would be a new descriptor
  field; it is left for a follow-up.

### 8. Optional runtime validation — landed

- **Four switches.** `Checks { requests, replies }` on each side. A provider
  registers them with the service; a caller passes them per call with a
  `ServiceValidator` it compiled once.
- **Unary and server-streaming.** On a stream the response schema describes
  one item and every item is checked. A checking provider withholds the first
  item that fails and every item after it, and ends the stream there with
  the reply-invalid status. It does not wait for the handler: the handler is
  cancelled, since one that ignores its sink would keep the caller waiting. A checking caller gets the violation in place of the
  first item that fails, and the stream is cancelled there.
- **One implementation, in the core.** `ValidatingHandler` and
  `ValidatingStreamingHandler` (`cortex::rpc_validation`) wrap any handler and
  work on the bodies as bytes. The response sink gained an item check
  (`RpcResponseSink::with_item_check`) so a stream can be held to a schema.
- **Every binding forwards to it.** TypeScript, Python, Go and C expose a
  native `ServiceValidator` and validated serve calls. None carries a
  validator of its own.
- **Typed error.** A provider answers a bad request with status `0x8002` and a
  broken reply of its own with `0x8003`. The body begins
  `net-schema-violation:<direction>: `, since applications use that status
  band too. The marker is in the body and not a header because a stream's
  final frame carries no headers, and the body is the part of an error every
  binding hands its caller.
- **No new error kind in the bindings.** A caller's own check fails with the
  existing codec kinds (encode for a request, decode for a reply), which is
  what a body it cannot send or accept already raises and is not retried.
  One helper per language reads a violation back from either form.
- **A provider's broken reply is withheld**, never passed on as a success.
  What is said about it names the schema rule that failed and quotes nothing
  from the reply. An earlier version sent the validator's message, which
  quotes the failing value: up to 256 bytes of the text the check held back.
- **Checks do not change what a call can carry.** The bytes checked are the
  bytes sent, and a reply is decoded from the bytes that were checked, so an
  integer beyond 64 bits survives a validated call as it does a plain one.
- **Refused, not ignored:** a codec other than JSON, a check in a direction
  with no schema, a partly received announcement, and serving with checks a
  service that is not described.
- **Schemas are untrusted input.** One can only refer to itself, and its
  patterns are matched in linear time; a schema that needs more is refused
  when it is compiled.
- **Dependency.** `jsonschema` 0.66 with its default features off: those are
  what let a `$ref` be fetched over HTTP or read from a file.
- **Where it is built in.** In Rust it is behind core `service-validation`
  and SDK `validate`, off by default and outside `full`. The TypeScript,
  Python and Go bindings carry it in every build, as the owner decided on
  2026-12-18: it rides their `cortex` feature (Go: always on), so no build or
  release feature list changed.
- **C ABI.** Seven additive functions; `NET_RPC_ABI_VERSION` stays `0x0004`.
- **CI.** `service-validation` joins the unit job's feature list, and
  `validate` joins the SDK's test, lint and doc lists, so the tests run.

Not done:

- Client-streaming and duplex calls. A caller or handler checks each item
  with the validator itself. Asking for a check there is an error, not a
  no-op: the TypeScript and Python calls refuse `validate`, and Go's
  `ServeClientStreamWithOptions` / `ServeDuplexWithOptions` return
  `ErrChecksNotSupported`. Retried and hedged calls in TypeScript and
  Python run the checks (an earlier version dropped the option silently on
  all six).
- A typed helper in TypeScript or Python that derives the schema from a type.

### 9. Selecting providers by contract — landed

- **How a caller asks.** A request header on a service-name call, beside
  `net-where`: `net-service-contract` or `net-service-schema`. Routing reads
  it back and keeps only the providers that carry the matching selector tag.
  One helper feeds every service-name call shape, so they all honor it.
- **Why a header and not a field.** `CallOptions` is built by struct literal
  outside the workspace (`guards/org_api_probe` pins it), so a new field is a
  source break. A header breaks nothing, and TypeScript and Python reach it
  through the request headers they already accept.
- **Rust:** `CallOptionsExt::with_contract` and `with_schema_fingerprint`,
  `ServiceSelector`, and `find_service_nodes_matching` for the lookup alone.
- **TypeScript and Python:** `contractHeader` / `schemaFingerprintHeader` in
  `@net-mesh/sdk`, `contract_header` / `schema_fingerprint_header` in
  `net_sdk`. Go typed calls take no request headers, as with `net-where`.
- **Exact match only.** Nothing is compared structurally.
- **A call that names nothing is routed as before.**
- **A provider that does not describe the service is on no contract** and is
  never selected by a caller that names one.
- **No match is said distinctly.** `NoRoute` with a reason beginning
  `no provider matches the selector` and the number of providers, against
  `no nodes advertise` when nobody serves the service. The reason is text
  because it then reaches every binding unchanged; the prefix is a shared
  constant.
- **A value no provider could announce** is refused when the header is built.
  One that arrives anyway matches nobody; it is never treated as absent.
- Not done: a provider refusing a call that names another contract than its
  own. Selection reflects what the caller has heard announced, like all
  discovery, so a provider that changed contract a moment ago can still be
  reached once.

## Tests

- Round-trip through both announcement formats, and through a real two-node
  discovery.
- Interop with a peer that predates the fields, in both directions.
- An undeclared service's announcement is byte-identical before and after.
- An oversized schema is refused at serve time, not dropped silently.
- Providers of one service that disagree on the schema are reported as they
  are, per provider, never merged.
- A descriptor declared for an org-scoped service is never sent, in the clear
  or otherwise.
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
- Descriptors for org-scoped (private) services (see phase 2).
- Validation for codecs other than JSON.
- Rust type generation. Rust callers share types at compile time.

## Status

- Design decisions 1–7: agreed 2026-12-18.
- The owner asked for all nine phases to be built on 2026-12-18.
- Phases 1–7: landed.
- Phase 8: landed, in Rust and in the TypeScript, Python, Go and C
  bindings, for unary and server-streaming calls.
- Phase 9: landed.
