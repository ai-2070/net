# Cross-binding capability fixtures

Golden-vector fixtures pinning the wire format of capability-system features that bindings (Node / Python / Go) consume. Same pattern as `tests/cross_lang_nrpc/golden_vectors.json` for nRPC; each binding's compat test loads the same fixture and asserts byte-identical encoding / structural equivalence with the Rust reference.

Phase 5.B + 1 of `docs/internal/plans/CAPABILITY_ENHANCEMENTS_PLAN.md`. Surfaced through Phase 9 of `docs/internal/plans/CAPABILITY_SYSTEM_SDK_PLAN.md`.

## Files

### `predicate_nrpc_envelope.json`

Pins the `Predicate` → `PredicateWire` → JSON-encoded header value contract:

- The `wire` field of each case is the canonical JSON-encoded `PredicateWire` that lands in the `net-where` request header (per `behavior::predicate::predicate_to_rpc_header`).
- Each binding's compat test:
  1. Loads the fixture entry.
  2. Deserializes the `wire` JSON into its native `PredicateWire` type.
  3. Re-serializes through its native encoder.
  4. Asserts byte-equal to the original.
- This pins both the encoder AND the decoder are byte-stable across bindings — a Node client encoding a predicate and a Go service decoding it interop without surprise.

The covered shapes span the full AST: leaves of every variant, `And` with mixed costs, `Or` short-circuit candidate, `Not` over a leaf, deeply-nested `And-of-Or-of-And + Not`. Adding a new `Predicate` variant requires extending this fixture in the same coordinated commit (per `CAPABILITY_SYSTEM_SDK_PLAN.md` Locked decision § "Predicate AST evolution lands cross-binding").

### `predicate_eval.json`

Pins the `Predicate::evaluate_unplanned(ctx)` boolean output for representative `(predicate, tags, metadata)` triples:

- `wire` is the canonical `PredicateWire` for the predicate.
- `tags` is a wire-format string array (`hardware.gpu`, `software.os=linux`, …).
- `metadata` is a `string→string` map.
- `expected` is the boolean the substrate returns from `evaluate_unplanned(ctx)`. The Rust integration test asserts the planner-equivalence: `evaluate(ctx) == evaluate_unplanned(ctx) == expected`.

Each binding loads the fixture, decodes the predicate, runs its host-language evaluator against the context, and asserts byte-identical boolean output. Pins:
- Leaf semantics — axis-tag matching across `AxisPresent` / `AxisValue` shapes; numeric coercion (rejects non-numeric values); semver triple parsing + caret-compatibility band; metadata lookup.
- Composite recursion — short-circuiting `And` / `Or`; `Not` inversion; arbitrary depth.
- Real-world predicates — `(GPU OR ≥64GB) AND has-intent AND NOT decommissioning AND python≥3.10`, with both passing and failing contexts, including the OR's memory-only branch.

Phase 9c of `docs/internal/plans/CAPABILITY_SYSTEM_SDK_PLAN.md`. SDKs that expose a host-language `evaluatePredicate(pred, tags, metadata)` consume this fixture in their per-binding test suites.

### `predicate_eval_partial.json`

Pins `Predicate::evaluate_partial(ctx, complete)`, the three-valued (Kleene) evaluator over a capability set that may be only partly known — capability parts, decision 2 of `docs/internal/plans/CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md` (slice 6):

- `wire`, `tags` and `metadata` as in `predicate_eval.json`;
- `complete` is the snapshot's flag (`false` only for a peer announcing as capability parts whose current era has not fully arrived);
- `expected` is `"true"`, `"false"` or `"unknown"`.

A leaf that holds is true; one that does not is false on a complete set and unknown on an incomplete one (whatever the reason, a present tag whose value fails the test included). `not` keeps unknown; `and` is false if any child is, else unknown if any is; `or` is true if any child is, else unknown if any is (so an empty `and` is true and an empty `or` false). On a complete set the verdict equals two-valued evaluation. Consumers: `tests/cross_lang_capability_fixtures.rs` (Rust), `sdk-ts/test/capability_enhancements.test.ts` (`evaluatePredicatePartial`), `sdk-py/tests/test_capability_enhancements.py` (`evaluate_predicate_partial`).

### `announce_refusal_vectors.json`

The typed announce refusal (capability parts, slice 6): one canonical instance of every `net::error::AnnounceRefusal` variant with its `kind`, `message`, `wire` (`announce_refused:<kind>: <message>`) and the core `AdapterError` text. GENERATED from the classifier by `error::tests::the_announce_refusal_fixture_matches_the_classifier` (regenerate with `NET_REGENERATE_ANNOUNCE_REFUSAL_FIXTURE=1`); never hand-edit. Bindings recover the kind through Rust (`announceRefusalKind` in the Node binding / TS SDK, `announce_refusal_kind` in the Python binding) and assert it against every vector; Go receives `NET_ERR_CAPABILITY_REFUSED` (-138) for every kind.

### `predicate_trace.json`

Pins `Predicate::evaluate_with_trace(ctx)` output for representative `(predicate, tags, metadata)` triples — the cost-ordered, short-circuiting trace evaluator. Phase 9d slice of `docs/internal/plans/CAPABILITY_SYSTEM_SDK_PLAN.md`.

- `wire` is the canonical `PredicateWire`.
- `tags` + `metadata` form the evaluation context.
- `expected_result` is the boolean the substrate returns.
- `expected_trace` is a `{label, result, children}` tree mirroring `ClauseTrace`. Each leaf carries a one-line `label` per the substrate's `debug_label` (e.g. `Exists(hardware.gpu)`, `MetadataEquals(intent=ml-training)`, `StringPrefix(software.os starts with "linux")`); composites carry the planner-ordered subset of children that actually ran.

Coverage spans every composite shape: leaf hit / miss; And short-circuit (sibling dropped from trace); And full-evaluation (no short-circuit); Or short-circuit; Or all-false (every child in trace); Not inversion (single child carrying pre-negation result).

The fixture also pins the planner's stable cost-sort: in the `and_runs_all_when_no_short_circuit` case, both children are true but `MetadataExists` (cost 10) appears before `Exists` (cost 20) in the trace, even though the AST declared them in the reverse order. Implementations must use a stable sort by `static_cost` to match.

### `predicate_debug_report_redacted.json`

Pins `redactMetadataKeys(report, keys)` — the SDK-side scrubber that rewrites metadata-clause labels to hide sensitive predicate values before persisting / sharing a debug report. Phase 9d redaction of `docs/internal/plans/CAPABILITY_SYSTEM_SDK_PLAN.md`.

- `report` is a previously-aggregated `PredicateDebugReport`.
- `redact_keys` is the array of metadata key names whose values should be scrubbed.
- `redacted_report` is the expected output: each metadata-clause label whose key matches has its value rewritten to `<redacted>`; structurally-identical redacted labels merge their `evaluated`/`matched` counts. Output sorted by label.

Redaction rules (see `redaction_rules` in the fixture):
- `MetadataEquals(<key>=<value>)` → `MetadataEquals(<key>=<redacted>)`
- `MetadataMatches(<key> contains "<pattern>")` → `MetadataMatches(<key> contains "<redacted>")`
- `MetadataNumericAtLeast(<key> >= <threshold>)` → `MetadataNumericAtLeast(<key> >= <redacted>)`
- `MetadataExists(<key>)` — unchanged (no value to redact).
- All non-metadata labels (`Exists`, `Equals`, `NumericAtLeast`, `SemverAtLeast`, `Or`, `And`, `Not`, etc.) — unchanged.

There is no Rust-SDK-level redaction (Phase 6 of `CAPABILITY_ENHANCEMENTS_PLAN.md` defined the API but only the trace + aggregator landed in the Rust SDK); the C ABI (`net_predicate_redact_metadata_keys`, `src/ffi/predicate_debug.rs`) and each binding implement it host-side.

### `predicate_debug_report.json`

Pins `PredicateDebugReport::from_evaluations(pred, contexts)` output for representative `(predicate, corpus)` pairs — the per-clause aggregator that operators reach for to answer "how often did each clause fire / match across this candidate set". Phase 9d full of `docs/internal/plans/CAPABILITY_SYSTEM_SDK_PLAN.md`.

- `wire` is the canonical `PredicateWire`.
- `contexts` is an array of `{tags, metadata}` evaluation contexts (the corpus).
- `expected_total_candidates` is `len(contexts)`.
- `expected_matched` is the count of contexts the predicate returned `true` for.
- `expected_clause_stats` is an array of `{label, evaluated, matched}` records sorted by `label` (the substrate uses `BTreeMap` so iteration is in label order); each binding sorts the same way before comparing.

Coverage: empty corpus → zero everything; single-leaf corpus with a mix of hits/misses; And short-circuit (cheap leaf evaluated every time, expensive only when cheap matches); Or short-circuit (cheap evaluated every time, expensive only when cheap fails); structurally-equal clauses across different AST positions merging into one label entry; Not inversion (post-negation match count on the Not node, pre-negation on the inner clause).

### `capability_validation.json`

Pins `validate_capabilities(caps)` output for representative `caps` payloads. Phase 9a of `docs/internal/plans/CAPABILITY_SYSTEM_SDK_PLAN.md`.

- Each case carries a wire-format `caps` (`{ "tags": [...], "metadata": {...} }`) plus the `expected_errors` + `expected_warnings` arrays a conformant validator emits.
- Bindings sort their output canonically (each list sorted by `JSON.stringify` / equivalent of each entry) before comparing.
- Coverage spans every `SchemaError` kind that fires today (`type_mismatch` for numeric / presence / bool; `index_malformed`) plus every `ValidationWarning` kind (`unknown_key`, `legacy_tag`). Reserved-prefix tags pass through unchecked. The `metadata_oversize` warning is exercised by per-binding unit tests rather than the fixture (a 5 KB padded metadata value is awkward to embed in JSON).

The fixture's top-level `schema_metadata_soft_cap_bytes` field pins the substrate's `METADATA_SOFT_CAP_BYTES` constant (`4096`) — bindings assert their soft-cap constant matches.

### `placement_score.json`

Pins `StandardPlacement::placement_score(target, artifact)` for representative `(config, candidate, artifact)` triples — the substrate's multi-axis composition matrix. Phase 7 / locked-decisions fixture from `docs/internal/plans/CAPABILITY_SYSTEM_SDK_PLAN.md`.

- `config` is a subset of `StandardPlacement` settings. Currently the schema covers the deterministic axes:
  - `scope_filter`: array of scope-label strings (e.g. `"scope:tenant:foo"` or the body-only form `"tenant:foo"`); omit the field to disable the axis.
  - Other axes (`proximity`, `anti_affinity`) are excluded — their config requires runtime closures (`RttLookup` / `LeadershipStatsLookup`) that aren't serializable.
- `candidate` is the wire-format `{node_id, tags, metadata}` for a single placement candidate. Tags are inserted via the privileged `Tag::parse` path so reserved-prefix tags (`scope:`, `causal:`, etc.) survive — `add_tag` would reject them.
- `artifact` is `{kind: "daemon", required: {...}, optional: {...}}` where `required` and `optional` are wire-format `CapabilitySet`s. The substrate's hard-constraint check vetoes if any `required.tags` entry is absent from the candidate's tags.
- `expected_score` is the float the substrate returns from `placement_score`, OR `null` for a hard veto (`None`). Bindings consume this fixture (when they ship local `StandardPlacement` reimplementations) and assert their score matches Rust's reference output to within `1e-6`.

Coverage: default-config baseline (1.0); hard-required check (veto + pass); scope-axis match / mismatch / no-scope-tags / disabled; resource-axis permissive-no-data path. Intent / colocation cases are reserved for follow-up — the registry / metadata wiring is non-trivial.

### `capability_set_diff.json`

Pins the `CapabilitySet::diff(prev)` output for representative `(prev, curr)` pairs:

- `prev` and `curr` are the wire-format JSON representation of `CapabilitySet` (`{ tags: [...], metadata: {...} }` post Phase A.5.N.3).
- `expected_added_tags` / `expected_removed_tags` are sorted-by-wire-form arrays of tag strings.
- `expected_metadata_changes` is a sorted-by-key array of changes with `{kind, key, ...}` shape; `kind` is `"added"` / `"removed"` / `"updated"` (the substrate's `MetadataChange` enum variants).
- Each binding computes `curr.diff(prev)`, normalizes its output (sort tag arrays by wire form; sort metadata changes by key), compares to `expected_*`.

Covers the load-bearing cases:
- Empty-vs-empty → empty diff.
- Tag added / removed.
- Metadata added / removed / updated.
- Combined tag + metadata changes.
- Key-rename surfaces as Removed + Added (NOT Updated — pins the contract that key identity changes are semantically distinct).
- Reserved-prefix tags + axis tags both diff correctly.

## Regeneration

For now, hand-maintained alongside the corresponding Rust reference test (`tests/cross_lang_capability_fixtures.rs`). When a future binding's CI starts cross-checking, the recommended pattern (per `CAPABILITY_SYSTEM_SDK_PLAN.md` Phase 2) is to add a `cargo run --example gen_capability_fixtures` binary that emits these files deterministically — diffs against the committed copies catch drift.

The Rust reference test loads each fixture entry and:
- For `predicate_nrpc_envelope.json`: round-trips through `PredicateWire` ↔ `Predicate` and re-serializes; asserts byte-equal to the fixture.
- For `capability_set_diff.json`: parses `prev` + `curr`, computes `curr.diff(prev)`, normalizes, compares.

Failing the Rust test means either (a) the wire format drifted (loud signal — fix the implementation or update the fixture in the same commit), or (b) the fixture is stale (regenerate).

### `service_descriptor.json`

Pins what an nRPC service's `ServiceDescriptor` announces (`behavior::service_descriptor`, `docs/internal/plans/NRPC_SERVICE_RETURN_TYPES_PLAN.md`):

- `descriptor` is what the provider declares; an absent field is undeclared.
- `fingerprint` is the schema fingerprint, or `null` when neither a schema nor a codec is declared. The fixture's `description` gives the exact construction.
- `tags` is the full sorted tag set of a capability set holding only this service: `nrpc:<service>` and its selector tags.
- `metadata` is the set's metadata: the schemas and the codec name.
- `service_entry_body` is the canonical JSON body of the service's entry in the parts format. It is `{}` when nothing selectable is declared, which is what every service's body was before descriptors existed.

The case "schema text that is not canonical" has the same fingerprint as "return type only": the fingerprint is of the schema, not of its text. The Rust consumer is `the_service_descriptor_vectors_hold` in `src/adapter/net/behavior/capability_entry_tests.rs`. The values are printed by the ignored `print_service_descriptor_vectors` test beside it and committed by hand.
