---
title: Error Codes
description: This page enumerates every error type the core crate surfaces.
---
# Error Codes

This page enumerates every error type the core crate surfaces. Errors are organized by the operation they come from — ingestion, consumption, and adapter — and each variant includes the conditions under which it fires and the right response from a caller.

The crate uses `thiserror` throughout, so every variant has a Display impl and (where it wraps another error) a working `source()` chain. Pattern match on the variant when you need to make a decision; format the Display when you need to log.

## `IngestionError`

Returned from `EventBus::ingest()` and `EventBus::ingest_raw()`.

| Variant                  | Display                              | When it fires                                                                 | What to do                                                              |
|--------------------------|--------------------------------------|-------------------------------------------------------------------------------|-------------------------------------------------------------------------|
| `Backpressure`           | "backpressure: ring buffer full"     | Shard's ring buffer full + backpressure policy rejected the event             | Apply your retry policy; the bus will not surface this if `Block` mode  |
| `Sampled`                | "event dropped due to sampling"      | Sampling/decimation policy dropped the event before it reached a shard         | Expected under sampling; no caller action needed                        |
| `Unrouted`               | "event has no routable shard"        | Hashed shard id is not in the routing table (e.g. mid-scaling)                | Back off briefly and retry — topology stabilizes within milliseconds    |
| `ShuttingDown`           | "event bus is shutting down"         | Bus is in shutdown; new ingests rejected                                       | Stop ingesting; flush downstream state and exit                         |
| `Serialization(_)`       | "serialization error: ..."           | Event payload couldn't be serialized                                            | Bug — investigate the payload; the error's source chain points at the underlying `serde_json::Error` |

`Unrouted` is distinct from `Backpressure` so callers can apply the right remediation. Backpressure says "the destination is full"; unrouted says "there's no destination right now." Pre-fix versions of the bus collapsed these into one variant, and callers applied back-off-and-retry to unrouted errors that wouldn't be fixed by waiting — they needed to retry until the topology settled, which is a different shape of retry.

## `ConsumerError`

Returned from `EventBus::poll()`.

| Variant                  | Display                              | When it fires                                                                 | What to do                                                              |
|--------------------------|--------------------------------------|-------------------------------------------------------------------------------|-------------------------------------------------------------------------|
| `Adapter(_)`             | "adapter error: ..."                 | Underlying adapter failed; the wrapped error is the adapter's                  | See `AdapterError` below; `is_retryable()` says whether to retry        |
| `InvalidCursor(_)`       | "invalid cursor: ..."                | Cursor in the request couldn't be decoded                                      | Don't pass that cursor again; start from current tail with no cursor    |
| `InvalidFilter(_)`       | "invalid filter: ..."                | Filter in the request couldn't be parsed or evaluated                          | Bug — investigate the filter; the message includes a parse position    |

A `ConsumerError::Adapter` wraps an `AdapterError`, so the full classification surface is available through the wrapped error. Use `From<AdapterError>` to convert, or pattern match on the wrapper.

## `AdapterError`

Returned from adapter operations (`Adapter::on_batch`, `Adapter::poll_shard`, `Adapter::flush`, `Adapter::shutdown`). Also wrapped in `ConsumerError`.

| Variant                  | Display                              | When it fires                                                                 | Classification                                                          |
|--------------------------|--------------------------------------|-------------------------------------------------------------------------------|-------------------------------------------------------------------------|
| `Transient(_)`           | "transient error: ..."               | Retryable failure (timeout, transient network issue)                          | `is_retryable() == true`                                                |
| `Fatal(_)`               | "fatal error: ..."                   | Unrecoverable state                                                            | `is_fatal() == true`                                                    |
| `Backpressure`           | "backend backpressure"               | Backend rejected for capacity reasons (Redis MAXLEN, JetStream MaxBytes, etc.) | `is_retryable() == true`                                                |
| `Connection(_)`          | "connection error: ..."              | Connection-level failure (refused, broken, reset)                              | Not retryable by default — covers both transient ("send failed") and permanent ("not initialized") cases without distinguishing |
| `Shutdown`               | "adapter is shut down"               | Adapter was asked to stop and is no longer accepting work                      | `is_shutdown() == true`; distinct from `Connection` so callers can tell "we asked it to stop" from "transport failure" |
| `Serialization(_)`       | "serialization error: ..."           | Adapter couldn't serialize/deserialize event data                              | Not retryable; bug in payload or adapter codec                          |

### Classification methods

```rust
impl AdapterError {
    pub fn is_retryable(&self) -> bool;
    pub fn is_fatal(&self) -> bool;
    pub fn is_shutdown(&self) -> bool;
}
```

The bus's dispatch loop reads these to decide what to do with a failed batch:

- **Retryable.** The batch is requeued with an exponential backoff up to a bounded number of attempts.
- **Fatal.** The batch is dropped, the bus's stats record the drop, and the error is logged at error level.
- **Shutdown.** The batch is dropped and ingestion is halted; the bus's shutdown is presumed to be in flight.
- **Connection (default).** Conservatively non-retryable. The bus skips the retry loop and drops the batch immediately. This avoids burning the retry budget on a backend that's gone for good.

The default decision for `Connection` errors is conservative on purpose. If you know your backend's connection errors are transient and you want them retried, return `AdapterError::Transient(...)` from your adapter instead.

## Subsystem-specific errors

Beyond the core trio, individual subsystems define their own error types. The ones most likely to surface in application code:

### `ScalingError`

The shard-mapper scaling error. The `EventBus` scaling methods are
`manual_scale_up(count: u16)` / `manual_scale_down(count: u16)`, and both return
`AdapterError`; `ScalingError` is the mapper-level type underneath.

| Variant                  | When it fires                                                                            |
|--------------------------|------------------------------------------------------------------------------------------|
| `InvalidPolicy(_)`       | The scaling policy was rejected — the string says why                                    |
| `AtMaxShards`            | Already at the configured shard ceiling                                                  |
| `AtMinShards`            | Already at the shard floor                                                               |
| `InCooldown`             | A scale operation is still inside its cooldown window; retry later                       |
| `ShardCreationFailed(_)` | The new shard couldn't be built — investigate                                            |

### `ConfigError`

Returned from `EventBusConfigBuilder::build()`.

One variant — match it, read the string to see which knob.

| Variant                  | When it fires                                                                            |
|--------------------------|------------------------------------------------------------------------------------------|
| `InvalidValue(_)`        | A configuration value was rejected; the string names the offending setting — a `num_shards` count out of range, inconsistent batch sizing (`max_events == 0`), a feature requested but not compiled in, … |

### Adapter-specific errors

Each shipped adapter has its own error type with backend-specific variants. The most useful ones from each:

- **`NetAdapter`** — `NetAdapterError::SessionFailed`, `NetAdapterError::RoutingFailed`, `NetAdapterError::AuthRejected`.
- **`RedisAdapter`** — wraps `redis::RedisError` with classification ("retryable" for read timeouts and replica failovers, "fatal" for auth failures).
- **`JetStreamAdapter`** — wraps `async-nats::Error` with similar classification.

These are surfaced through `AdapterError::Connection`, `AdapterError::Transient`, or `AdapterError::Fatal` as appropriate, so callers don't need to know the specific backend to apply the right policy. Match on the `AdapterError` variant, not on the inner error, unless you have a backend-specific reason.

### `TokenError`

Returned from the channel-auth token issuance and verification paths in `net::adapter::net::identity`.

| Variant                          | When it fires                                                                              | What to do                                                                 |
|----------------------------------|--------------------------------------------------------------------------------------------|----------------------------------------------------------------------------|
| `InvalidSignature`               | The token's signature doesn't verify                                                       | Reject; the credential is forged or corrupted                              |
| `InvalidFormat`                  | Wire bytes are too short or malformed                                                      | Reject; the credential is corrupted or garbage                            |
| `Expired`                        | Token's `not_after` is in the past, modulo the configured clock-skew window                | Re-issue from the current holder; tokens are time-bound on purpose         |
| `NotYetValid`                    | Token's `not_before` is in the future                                                      | Wait, or re-issue with an earlier validity window                          |
| `NotAuthorized`                  | No valid token covers the requested action                                                 | Request a token with the right scope (publish, subscribe, admin, delegate) |
| `DelegationNotAllowed`           | The token lacks the `DELEGATE` scope but tried to re-delegate                               | Issue from a token that carries delegate authority                        |
| `DelegationExhausted`            | Delegation depth hit zero and the token is being re-delegated                              | The chain has run out of remaining delegation hops                         |
| `Revoked`                        | A chain link is at or below its issuer's revocation floor                                   | Re-issue; kept distinct from `NotAuthorized` so you can tell a revoked credential from a never-authorized one |
| `ReadOnly`                       | Signing was attempted with a public-only (zeroized / read-only) keypair                    | You hold a verify-only key — it can't sign                                 |
| `ZeroTtl`                        | `duration_secs == 0` was passed to `try_issue`                                             | Issue with a non-zero TTL (a 0-TTL token is instantly `Expired`)          |
| `TtlTooLong`                     | Requested TTL exceeds the ceiling (`MAX_TOKEN_TTL_SECS`)                                    | Issue inside the bound; `issue_token` soft-clamps, `try_issue` returns this so callers can decide |

The TTL ceiling is a hard cap on the auth surface — issuing a token past one year is rejected on the fallible path and clamped on the SDK's infallible path. Long-lived grants need periodic re-issue, which re-checks the issuer's signing key and current policy.

### `TagMatcherError`

Returned from capability-tag matchers when the requested matcher can't be compiled or evaluated.

| Variant                                          | When it fires                                                                          | What to do                                                                 |
|--------------------------------------------------|----------------------------------------------------------------------------------------|----------------------------------------------------------------------------|
| `RegexNotBuiltIn { pattern }`                    | A `TagMatcher::Regex` was used against a build compiled without `--features regex`; carries the offending pattern | Rebuild with `--features regex` or use a non-regex matcher kind         |

The `regex` Cargo feature is off by default — regex matching adds about 1.1 MiB to binding artifacts, and most callers don't need it. Builds that do can opt in. Pre-v0.24 the regex-less fallback silently returned empty matches, which made misconfigured queries look indistinguishable from "no entries match"; v0.24 replaced that with the structured error above.

### nRPC errors (`RpcError`)

Returned from `call_typed`, `call_streaming_typed`, `call_client_stream_typed`, `call_duplex_typed`, and the underlying `MeshRpc` surface.

| Variant                | When it fires                                                                          |
|------------------------|----------------------------------------------------------------------------------------|
| `RpcError::NoRoute { target, reason }` | The target node id is unknown to the local mesh, or the reply-channel subscription couldn't be set up |
| `RpcError::Timeout { elapsed_ms }` | The call's deadline elapsed before a response arrived (the caller emits CANCEL) |
| `RpcError::ServerError { status, message, headers }` | The server returned a non-`Ok` `RpcStatus`; `headers` carries the structured sidecar (e.g. a `net-failure-schematic` verdict) |
| `RpcError::Transport(_)` | Underlying transport error (publish failure, encryption, …); wraps `AdapterError`   |
| `RpcError::Codec { direction, message }` | Request/response failed to encode/decode; `direction` is `CodecDirection::{Encode, Decode}` |
| `RpcError::CapabilityDenied { target, capability }` | The callee refused because the caller lacked the required capability      |
| `RpcError::Cancelled`  | A `MeshNode::cancel(token)` aborted the in-flight call                                 |

There is no `NoServer` / `NoMatchingServer` / `Panic` variant — a handler that panics or returns a typed application error surfaces as `ServerError { status, message, headers }`, carrying the wire-stable status codes `NRPC_TYPED_BAD_REQUEST` / `NRPC_TYPED_HANDLER_ERROR` (part of the cross-language fixture). The binding-native typed wrappers (TS / Python / Go) re-raise these as idiomatic exceptions.

A provider that checks calls against its service description ([Checking calls against a description](/docs/guides/nrpc#checking-calls-against-a-description)) answers a mismatch with one of two further application statuses. The message begins with a marker, so the status cannot be mistaken for an application's own use of the same code:

| Status | Constant | Message begins | Meaning |
|---|---|---|---|
| `0x8002` | `NRPC_SCHEMA_REQUEST_REJECTED` | `net-schema-violation:request: ` | The request did not match the declared request schema; the handler did not run |
| `0x8003` | `NRPC_SCHEMA_REPLY_INVALID` | `net-schema-violation:reply: ` | The handler's reply, or an item of its stream, did not match the declared response schema and was withheld; the provider's fault |

Both only occur when a provider registered the service with checks. A caller's own check fails with a codec error instead (encode for a request, decode for a reply) carrying the same marker. `provider_violation` (Rust), `schemaViolation` (TypeScript), `schema_violation` (Python) and `net.SchemaViolationOf` (Go) read either back.

### Organization errors (the `org:` vocabulary)

Returned from every organization-scoped call shape — `mesh.org(..)?.call`, `call_streaming`, `call_client_stream`, and `call_duplex` — and from the handles the streaming shapes return, so a midstream failure arrives as an `org:` item from the handle (`next` on an `OrgStream` or `OrgStreamRaw`, `send`/`finish` on an `OrgClientStreamCall`, the sink/stream halves of an `OrgDuplexCall`) rather than from the call that opened it. See [Private capabilities](/docs/guides/private-capabilities) and [Protected streaming](/docs/guides/protected-streaming). Unlike every other error on this page, this one is a **string vocabulary rather than a Rust enum**, because it has to survive four FFI boundaries unchanged. It is single-sourced from `OrgSdkError::to_wire`, pinned by `net/crates/net/tests/cross_lang_org/error_vectors.json`, and re-parsed identically by the Node, Python, Go, and C bindings.

The shape is `org:<domain>:<kind>[: <detail>]`. The detail is human-facing and **must not be parsed for semantics**.

| Domain             | Local? | Meaning                                                                    |
|--------------------|--------|----------------------------------------------------------------------------|
| `credentials`      | yes    | The local credential set could not authorize this call. Nothing was sent    |
| `discovery`        | yes    | No provider this credential set is authorized to call was found. Nothing was sent |
| `admission_denied` | no     | A provider's admission engine evaluated the call and refused it              |
| `rpc`              | no     | Transport, or a server error that is not an admission denial                |
| `unknown`          | no     | Parser / ABI fallback — this binding's vocabulary disagrees with the build   |

The domain is the load-bearing fact, and `is_local` is the question it exists to answer: *did anything leave this process?* Every binding exposes it directly and none asks you to re-parse the message — Rust `OrgErrorDomain::is_local()`, TypeScript `OrgError.isLocal` (with `classifyOrgError` to classify a raw thrown value), Python `ParsedOrgError.is_local` (from `parse_org_error` or `classify_org_error`), Go `OrgError.IsLocal()`, and in C the negative `NET_ORG_ERR_*` return codes, refined by the `org:` wire string in `out_err`. The individual local kinds are not enumerated here — they are pinned in the frozen fixture (`net/crates/net/tests/cross_lang_org/error_vectors.json`) that every binding is generated to parse.

Two properties of this vocabulary are deliberate and worth understanding before you write code against it.

**A binding that cannot classify a string reports `unknown`, never one of the four canonical domains.** Reporting `admission_denied` for an unparsed string would assert that a request reached a provider and that provider's admission engine ran — a claim the binding is in no position to make. `unknown` appearing in your logs means a version skew between a binding and the build it is talking to, not an authorization problem.

**Remote denials are coarse on purpose.** `admission_denied` carries exactly one of `denied`, `not_supported`, or `unavailable`, with no detail at all — it is the one domain rendered *reasonlessly*, so the wire form is exactly `org:admission_denied:denied`, `…:not_supported`, or `…:unavailable`, never with a trailing detail segment. A precise remote reason would be a credential oracle — an attacker could walk it to learn which part of a credential set was wrong. The detailed reason is recorded provider-side for audit and never crosses the wire. Do not write caller logic that branches on a finer remote reason; there isn't one.

**The streaming shapes add refusals the unary shape cannot produce**, and each maps into the same coarse buckets:

- A streaming opening against a service registered **unary** is refused `not_supported` — a unary registration never admits streaming flags.
- An opening whose frame flags or proof kind disagree with the **registered** shape is coarse `denied`: the caller was authorized for the service and asked for the wrong shape, which is a denial on the merits rather than an unsupported surface.
- An opening whose explicitly requested deadline exceeds the provider's maximum protected lifetime is refused at opening, and so is an opening whose proof session-binding does not equal the receiving session's Noise handshake hash. Both are coarse `denied`; the binding check is what makes a proof captured from one session unusable on another.
- A refusal because the provider cannot admit *right now* — its protected-stream capacity is spent, or an item it could not deliver latched `ResourceExhausted` — is coarse `unavailable`. It is the one bucket worth retrying.
- A revocation that lands while a stream is live is not an opening refusal at all — it retires the call, and the stream delivers one final `denied` item before it ends.

The `org:rpc:` kinds reuse the `RpcError` vocabulary above (`timeout`, `no_route`, `cancelled`, `server_error`, `transport`, `codec_encode`, `codec_decode`, `capability_denied`) rather than minting second names for the same conditions.

### Subnet authority errors (the `subnet:` vocabulary)

Returned from subnet-authority configuration and provisioning — constructing a mesh with `subnet_authorities` / `subnet_exports`, installing gateway credential sets, declaring boundaries, applying control facts, and resolving a named export at serve time. Like the `org:` vocabulary it is a **string envelope rather than a Rust enum**, single-sourced from Rust, pinned by `net/crates/net/tests/cross_lang_subnet/stable_kinds.json`, and consumed by the Node, Python, Go, and C bindings.

The shape is `subnet:<kind>[: <detail>]`, and unlike `org:` there are no domains — because every `subnet:` error is **local and startup-shaped**: a configuration, decode, or install was refused before (or without) any node-state mutation. Nothing ever left the process. A *remote* refusal of an exported call is never a `subnet:` error; it surfaces through the `org:` taxonomy above, so a caller cannot probe a provider's subnet configuration through error kinds.

Two bands of kinds:

| Band | Examples | Source |
|---|---|---|
| Core verifier refusals | `unknown_authority`, `wrong_topology_epoch`, `scope_not_ancestor`, `revoked`, `issuer_attenuation_broadened`, `expired`, `invalid_signature`, `invalid_format` | the credential/fact verifier — why an *artifact* was refused |
| Local configuration | `unknown_export_name`, `duplicate_export_name`, `empty_authority_roots`, `invalid_id_hex`, `path_too_deep`, `invalid_path_level`, `invalid_access` | the binding conversion layer — why a *configuration* never reached the core |

Three properties worth knowing before writing code against it:

- **Serve-registration failures wrap the envelope** (`… failed: subnet:unknown_export_name: …`) rather than leading with it. Every binding classifier SCANS for the token rather than requiring it at position 0, and the token ends at the next colon or whitespace: `parseSubnetKind` / `classifySubnetError` (Node), `net.subnet.parse_subnet_kind` or the raised exception's `.kind` (Python), `ParseSubnetKind` / `errors.Is(err, ErrSubnet)` (Go), the `NET_ORG_ERR_SUBNET` return code plus the `out_err` wire (C). Classify on the type and kind — never on message text, which carries operator prose that is not part of the contract.
- **An unrecognized kind passes through verbatim as data.** A binding never remaps a kind it does not know onto one it does — the same anti-counterfeiting rule as `org:`'s `unknown` domain.
- **`applied: false` from a control fact is not an error at all.** It is an authenticated stale/idempotent outcome — the fact verified but changed nothing. Don't retry it.

### Per-peer stream errors (`StreamError`)

Returned from the per-peer stream API on `MeshNode`.

| Variant                        | When it fires                                                                          |
|--------------------------------|----------------------------------------------------------------------------------------|
| `StreamError::Backpressure`    | The stream's outbound queue is full — no packets were enqueued; retry, drop, or surface. The retry-safe case (`send_with_retry` handles it automatically) |
| `StreamError::NotConnected`    | The underlying session is gone (peer disconnected, never connected, or the stream was closed) |
| `StreamError::Transport(_)`    | Underlying transport failure (socket / encryption error); wraps the adapter-level error's message |

`WindowFull` and stream reset live *below* this surface — the tx-credit admittance value and the `SUBPROTOCOL_STREAM_RESET` wire message, respectively — they are not `StreamError` variants.

## A note on credentials in URLs

Adapter constructors and `Debug` impls scrub `user:password@` from connection URLs before logging or rendering. A misconfigured operator who put a password directly in the URL won't leak it into log sinks — the redactor identifies the rightmost `@` in the authority component and replaces the userinfo with `[REDACTED]`.

This is per-adapter behavior, not part of the error API itself, but it shows up in `Debug` output of every adapter config and is worth knowing about when reading logs.
