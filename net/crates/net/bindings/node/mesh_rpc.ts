// Typed nRPC wrappers + retry / hedge / circuit-breaker helpers.
//
// Sits on top of the raw napi `MeshRpc` class (in index.js):
// translates typed JS objects to/from JSON-encoded Buffers,
// leaves errors as prefixed plain `Error`s for the caller to
// classify (see the convention note below), and provides
// pure-JS implementations of the resilience policies that mirror
// the Rust SDK's defaults.
//
// Usage:
//   import { NetMesh } from '@net-mesh/core'
//   import { TypedMeshRpc, RetryPolicy } from '@net-mesh/core/mesh_rpc'
//
//   const mesh = await NetMesh.create({ ... })
//   const rpc = TypedMeshRpc.fromMesh(mesh)
//
//   const handle = rpc.serve('echo', async (req) => req)
//   const reply = await rpc.call(targetId, 'echo', { hello: 'world' })
//
//   // With retry:
//   const policy = new RetryPolicy({ maxAttempts: 3 })
//   const reply = await rpc.callWithRetry(targetId, 'echo', req, undefined, policy)

// Convention: every error this module throws is a plain `Error`
// with a stable `nrpc:<kind>:` message prefix. User code's catch
// sites should call `classifyError(e)` from `@net-mesh/core/errors`
// to reconstruct a typed `RpcError` subclass. This matches the
// pattern used by the rest of the binding (cortex / netdb).
//
// Why not throw typed errors directly? Vitest's bundler can cache
// CJS modules separately from their ESM-imported equivalents,
// producing two distinct class identities — and `instanceof`
// fails across that boundary. Throwing plain `Error` and letting
// the consumer's `classifyError` reconstruct the typed instance
// in the consumer's module context sidesteps the issue.
//
// Predicates inside this module (`defaultRetryable`,
// `defaultBreakerFailure`) inspect `err.name` (a runtime string,
// dual-module-safe) and `err.message` prefix.

// ============================================================================
// Native binding shape — runtime-loaded via require('./index').
//
// The auto-generated `index.d.ts` shipped today was emitted from
// a napi build without the `cortex` feature, so it doesn't carry
// types for `MeshRpc` / `ServeHandle` / `RpcStream`. Released
// builds (which DO include cortex) provide these classes at
// runtime — we declare a minimal structural shape here so
// the TS source compiles independently of which features the
// linked .node binary was built with.
// ============================================================================

/**
 * Per-call options forwarded to the raw napi `MeshRpc`. Mirrors
 * the napi `CallOptions` struct. Routing policy + trace context
 * land in a later phase.
 */
export interface CallOptions {
  /** Hard deadline, milliseconds from now. */
  deadlineMs?: number
  /**
   * Streaming-only: initial credit window for per-streaming-
   * response flow control. `undefined` → 64 chunks.
   */
  streamWindowInitial?: number
  /**
   * Client-streaming and duplex only: initial credit window for
   * UPLOAD-direction flow control. `undefined` → unbounded.
   *
   * The napi `CallOptions` has always carried this and mapped it into
   * core, and this file already referenced it in `callDuplex`'s docs
   * and on `flowControlled()` — but the interface omitted it, so a
   * typed caller could not set it without an `as any` cast. `tsc`
   * answered `TS2353: 'requestWindowInitial' does not exist in type
   * 'CallOptions'`, which reads like the feature is missing rather
   * than the declaration.
   */
  requestWindowInitial?: number
  /**
   * Caller-driven cancellation. Pass an `AbortSignal`; the typed
   * wrapper attaches a one-shot listener that aborts the in-
   * flight call. The call rejects with `RpcCancelledError`.
   * Recognized by `TypedMeshRpc` only — the raw napi `MeshRpc`
   * uses `cancelToken` directly.
   */
  signal?: AbortSignal
  /**
   * Raw cancel token (advanced; usually set automatically by the
   * typed wrapper from `signal`). Mint via
   * `MeshRpc.reserveCancelToken()` and pair with
   * `MeshRpc.cancelCall(token)`. Most users should use `signal`
   * instead.
   */
  cancelToken?: bigint
  /**
   * Caller-supplied request headers, appended to the wire
   * `RpcRequestPayload.headers`. Used for application-level metadata
   * the server needs at dispatch-time — most notably the
   * `net-where:` predicate header for Phase 9b
   * predicate-pushdown filtering.
   *
   * Convenience: build entries via `whereHeader(pred)` from
   * `@net-mesh/sdk` for predicate-pushdown.
   */
  requestHeaders?: RpcRequestHeader[]
  /**
   * Check this call's bodies against a service's schemas: the request
   * before it is sent, the reply (or each item of a stream) before it is
   * returned. Recognized by `TypedMeshRpc` only. See
   * {@link CallValidation}.
   */
  validate?: CallValidation
}

/**
 * A service's schemas, compiled once, ready to check JSON bodies. Build
 * one per service and keep it: from a description you hold
 * ({@link compileServiceValidator}) or from what a provider announced
 * ({@link TypedMeshRpc.serviceValidator}).
 *
 * A body that does not match throws `nrpc:codec_encode:` (a request) or
 * `nrpc:codec_decode:` (a reply); {@link schemaViolation} reads it back.
 */
export interface ServiceValidator {
  /** The service these schemas belong to. */
  readonly service: string
  /** Whether a request schema is held. */
  readonly checksRequests: boolean
  /** Whether a response schema is held. */
  readonly checksReplies: boolean
  /** Check a request body, as JSON text. */
  checkRequest(body: Buffer): void
  /** Check a response body, or one item of a stream, as JSON text. */
  checkReply(body: Buffer): void
}

/**
 * Which of a call's bodies to check, and against what. Each direction is
 * switched on its own; neither is on unless you say so.
 *
 * - `requests`: the request is checked before it is sent. One that fails
 *   is not sent.
 * - `replies`: the reply is checked before it is returned. On a stream
 *   every item is checked; the first that fails is thrown in its place
 *   and the stream is cancelled.
 *
 * Asking for a direction the validator has no schema for is refused
 * before anything is sent.
 *
 * Honored by `call`, `callService`, `callStreaming`,
 * `callServiceStreaming`, `callWithRetry` and `callWithHedgeTo`.
 * `callClientStream` and `callDuplex` do not check bodies, and refuse the
 * option instead of ignoring it.
 */
export interface CallValidation {
  validator: ServiceValidator
  requests?: boolean
  replies?: boolean
}

/**
 * Which bodies a provider checks against the description it declared for
 * the service ({@link TypedMeshRpc.describeService}). Each direction is
 * switched on its own.
 */
export interface ServeValidation {
  /** Check each request before the handler runs. */
  requests?: boolean
  /** Check each reply, or each item of a stream, before it is sent. */
  replies?: boolean
}

/** Options for {@link TypedMeshRpc.serve} and `serveStreaming`. */
export interface ServeOptions {
  validate?: ServeValidation
}

/**
 * A body that did not match the schema declared for it: who checked, and
 * which body. Read from an error with {@link schemaViolation}.
 */
export interface SchemaViolation {
  /** `provider`: the node serving the call. `caller`: this node. */
  side: 'provider' | 'caller'
  direction: 'request' | 'reply'
  /** What did not match, and where in the body. */
  detail: string
}

/**
 * Single request-header entry. Names follow the lowercase
 * `cyberdeck-*` / `nrpc-*` convention.
 */
export interface RpcRequestHeader {
  name: string
  /**
   * Header value bytes. For text-like headers (predicates,
   * trace-context), encode with `Buffer.from(str)`.
   */
  value: Buffer
}

/**
 * Handle returned by {@link TypedMeshRpc.serve}. Calling `close()`
 * unregisters the service; in-flight handlers continue to
 * completion. Always call `close()` explicitly when done — V8 GC
 * eventually finalizes the underlying napi class but timing is
 * non-deterministic.
 */
export interface ServeHandle {
  close(): void
  isClosed(): boolean
}

/**
 * Raw napi `MeshRpc` shape. Test stubs and the runtime-loaded
 * `native.MeshRpc` instance both conform to this interface. Used
 * as the `TypedMeshRpc` constructor parameter type.
 */
/**
 * What a service declares about itself. Every field is optional; a
 * service that declares nothing is announced by name alone.
 *
 * A description is the provider's claim. Nothing checks a request or a
 * reply against it.
 */
export interface ServiceDescriptor {
  /** JSON Schema of the request body, as text. */
  inputSchema?: string
  /**
   * JSON Schema of the response body, as text. For a streaming service
   * it describes one item, not the stream.
   */
  outputSchema?: string
  /**
   * The codec the bodies travel in (`json`, `raw`, …). A JSON Schema
   * describes the JSON form of a value, so a caller needs this to know
   * whether the schema is what it will see on the wire.
   */
  codec?: string
  /**
   * A version of the service's contract, chosen by the provider: 1 to 64
   * of `a-z`, `0-9`, `.`, `_`, `-`. The selector to use when providers
   * are written in more than one language, whose derived schemas (and so
   * fingerprints) differ even when their types agree.
   */
  contract?: string
}

/** What a provider announced about one of its services. */
export interface AnnouncedService {
  inputSchema?: string
  outputSchema?: string
  codec?: string
  contract?: string
  /** The schema fingerprint the provider announced. */
  fingerprint?: string
  /**
   * Whether the announced fingerprint is the one the announced schemas
   * and codec produce. `false` means the announcement is inconsistent, or
   * that part of it has not arrived yet: schemas travel apart from the
   * service's own entry.
   */
  whole: boolean
}

/** One provider's description of a service. */
export interface ProviderService {
  nodeId: bigint
  service: AnnouncedService
}

/** One of a node's services. */
export interface NamedService {
  name: string
  service: AnnouncedService
}

/**
 * A service's description. It lasts until `close()` or the mesh's
 * `shutdown()`, whether or not this handle is kept referenced.
 */
export interface ServiceDescription {
  /** The service described. */
  readonly service: string
  /**
   * Withdraw the description. The service keeps running, announced by
   * name alone. Idempotent.
   */
  close(): void
  isClosed(): boolean
}

export interface RawMeshRpc {
  serve(service: string, handler: (req: Buffer) => Promise<Buffer>): ServeHandle
  call(
    targetNodeId: bigint,
    service: string,
    request: Buffer,
    opts?: CallOptions,
  ): Promise<Buffer>
  callService(
    service: string,
    request: Buffer,
    opts?: CallOptions,
  ): Promise<Buffer>
  callStreaming(
    targetNodeId: bigint,
    service: string,
    request: Buffer,
    opts?: CallOptions,
  ): Promise<RawRpcStream>
  /**
   * Capability-routed streaming. Optional in the interface for
   * backwards-compat with hand-rolled `RawMeshRpc` test stubs that
   * predate the streaming-caller addition; required on real napi-
   * backed bindings.
   */
  callServiceStreaming?(
    service: string,
    request: Buffer,
    opts?: CallOptions,
  ): Promise<RawRpcStream>
  /**
   * Open a client-streaming call. Returns a `RawClientStreamCall`
   * — push chunks via `send`, then `finish` to await the terminal
   * response.
   */
  callClientStream(
    targetNodeId: bigint,
    service: string,
    opts?: CallOptions,
  ): Promise<RawClientStreamCall>
  /**
   * Register a client-streaming handler. The handler receives a
   * `RawRequestStream` and returns the terminal response as a
   * Buffer. Throw `appError(code, body)` to surface a typed
   * Application status.
   */
  serveClientStream(
    service: string,
    handler: (stream: RawRequestStream) => Promise<Buffer>,
  ): ServeHandle
  /**
   * Open a duplex call. Both `requestWindowInitial` (upload flow
   * control) and `streamWindowInitial` (download flow control)
   * on `CallOptions` are independently opt-in.
   */
  callDuplex(
    targetNodeId: bigint,
    service: string,
    opts?: CallOptions,
  ): Promise<RawDuplexCall>
  /**
   * Register a duplex handler. The napi side passes a 2-tuple
   * `[stream, sink]` to the handler (per the
   * `DuplexHandlerArgs::ToNapiValue` impl in the napi binding).
   * Handler returns a terminal Buffer that the substrate discards;
   * intermediate chunks come from `sink.send`. Throw
   * `appError(code, body)` to surface a typed Application status.
   */
  serveDuplex(
    service: string,
    handler: (args: [RawRequestStream, RawResponseSink]) => Promise<Buffer>,
  ): ServeHandle
  /**
   * Register a server-streaming handler. The napi side passes a
   * 2-tuple `[req, sink]` to the handler — the request Buffer plus
   * a sink to push chunks into. The Promise resolving signals
   * "handler done"; substrate emits the terminal frame at that
   * point. Throw `appError(code, body)` to surface a typed
   * Application status.
   *
   * Optional in the interface for backwards-compat with hand-rolled
   * `RawMeshRpc` test stubs that predate the streaming-serve
   * addition; required on real napi-backed bindings.
   */
  serveStreaming?(
    service: string,
    handler: (args: [Buffer, RawResponseSink]) => Promise<Buffer>,
  ): ServeHandle
  findServiceNodes(service: string): bigint[]
  /** See {@link TypedMeshRpc.serve} with `validate`. */
  serveValidated?(
    service: string,
    checkRequests: boolean,
    checkReplies: boolean,
    handler: (req: Buffer) => Promise<Buffer>,
  ): ServeHandle
  /** See {@link TypedMeshRpc.serveStreaming} with `validate`. */
  serveStreamingValidated?(
    service: string,
    checkRequests: boolean,
    checkReplies: boolean,
    handler: (args: [Buffer, RawResponseSink]) => Promise<Buffer>,
  ): ServeHandle
  /** See {@link TypedMeshRpc.serviceValidator}. */
  serviceValidator?(nodeId: bigint, service: string): ServiceValidator
  /**
   * Declare what `service` says about itself. Optional in the interface
   * for hand-rolled `RawMeshRpc` test stubs; present on real napi-backed
   * bindings. See {@link TypedMeshRpc.describeService}.
   */
  describeService?(
    service: string,
    descriptor: ServiceDescriptor,
  ): ServiceDescription
  /** See {@link TypedMeshRpc.serviceDescriptor}. */
  serviceDescriptor?(nodeId: bigint, service: string): AnnouncedService | null
  /** See {@link TypedMeshRpc.serviceDescriptors}. */
  serviceDescriptors?(service: string): ProviderService[]
  /** See {@link TypedMeshRpc.nodeServices}. */
  nodeServices?(nodeId: bigint): NamedService[]
  /**
   * Release this handle's reference to the mesh. Idempotent.
   *
   * `MeshRpc.fromMesh` clones the underlying `Arc<MeshNode>`, so an
   * outstanding handle makes `shutdown()` fail with
   * `GenericFailure: cannot shutdown: outstanding references exist`
   * until V8 finalizes the class — which is on no schedule the caller
   * controls. This is the way to release it on purpose.
   *
   * Serve handles are unaffected: they hold the registration, not this
   * envelope. Close them with their own `close()`.
   *
   * Declared late. `#[napi] pub fn close` has been on the Rust
   * `MeshRpc` since it was added for exactly this reason, but this
   * hand-written interface never listed it, so `rpc.raw.close()` — the
   * call the SDK's own `MeshNode.rpc()` documentation tells you to make
   * before `shutdown()` — did not type-check.
   */
  close(): void
  /** `true` once {@link RawMeshRpc.close} has been called. */
  readonly isClosed: boolean
  /** Mint a fresh cancel token (`bigint`). */
  reserveCancelToken(): bigint
  /** Abort the in-flight call associated with `token`. Idempotent. */
  cancelCall(token: bigint): void
  /**
   * Install (or clear with `null` / `undefined`) the caller-side
   * nRPC observer. The handler receives the napi POD
   * (`RawRpcCallEvent`); the typed wrapper layer normalizes into
   * a tagged-union {@link RpcCallEvent} before reaching user code.
   * See `TypedMeshRpc.setObserver` for the locked-decision
   * contract.
   */
  setObserver(
    observer: ((evt: RawRpcCallEvent) => void) | null | undefined,
  ): void
  /** Snapshot the per-service nRPC metrics registry. */
  metricsSnapshot(): RpcMetricsSnapshot
}

// ============================================================================
// Observer + metrics POD shapes (S2-B3). Wire-compatible with the
// napi `RpcCallEventJs` / `RpcMetricsSnapshotJs` / `ServiceMetricsJs`
// PODs surfaced by S2-A1; the typed wrapper passes them through
// without re-encoding.
// ============================================================================

/**
 * Status discriminant for an observed RPC call. Match on `kind`
 * before reading other fields; this is a string-tagged union
 * because the napi POD layer doesn't support TS discriminated
 * unions natively (the napi side flattens it to `statusKind:
 * string` + `statusMessage?: string` — see {@link RpcCallEvent}).
 */
export type RpcCallStatus =
  | { kind: 'ok' }
  | { kind: 'error'; message: string }
  | { kind: 'timeout' }
  | { kind: 'canceled' }

/**
 * Single observed RPC call boundary. Surfaced to the observer
 * callback installed via `TypedMeshRpc.setObserver`. Mirrors the
 * substrate's `RpcCallEvent` field-by-field — the typed wrapper
 * reconstructs the `RpcCallStatus` tagged union from the napi
 * POD's flat `statusKind` / `statusMessage` pair so user code
 * sees a TS-idiomatic discriminated union.
 */
export interface RpcCallEvent {
  /** 64-bit node id of the calling node. */
  caller: bigint
  /** 64-bit node id of the responding node. */
  callee: bigint
  /** Service / method name. */
  method: string
  /** Elapsed time in milliseconds. */
  latencyMs: number
  /** Tagged-union outcome. Match on `status.kind`. */
  status: RpcCallStatus
  /** Wire payload size of the request body (0 when not available). */
  requestBytes: number
  /** Wire payload size of the response body (0 when not available). */
  responseBytes: number
  /** v1 only emits `"outbound"`; `"inbound"` is reserved. */
  direction: 'outbound' | 'inbound'
  /** Unix-ms timestamp captured at fire time. */
  tsUnixMs: bigint
}

/**
 * Status-kind discriminants emitted on `RawRpcCallEvent.statusKind`
 * and consumed when normalizing into the tagged-union
 * {@link RpcCallStatus}. Prefer these constants over hard-coding
 * the string literal in `if (evt.statusKind === '...')` checks —
 * a typo on the literal silently never fires.
 *
 * Named `STATUS_KIND_*` to disambiguate from the wire-level
 * `STATUS_*` u16 status codes used by `RpcServerError`.
 */
export const STATUS_KIND_OK = 'ok' as const
export const STATUS_KIND_ERROR = 'error' as const
export const STATUS_KIND_TIMEOUT = 'timeout' as const
export const STATUS_KIND_CANCELED = 'canceled' as const

/** Direction-kind discriminants on `RawRpcCallEvent.direction`. */
export const DIRECTION_OUTBOUND = 'outbound' as const
export const DIRECTION_INBOUND = 'inbound' as const

export type StatusKind =
  | typeof STATUS_KIND_OK
  | typeof STATUS_KIND_ERROR
  | typeof STATUS_KIND_TIMEOUT
  | typeof STATUS_KIND_CANCELED

export type DirectionKind = typeof DIRECTION_OUTBOUND | typeof DIRECTION_INBOUND

/**
 * Raw napi observer event shape (POD with flat `statusKind` /
 * `statusMessage` strings). Internal — the typed wrapper
 * normalizes it into {@link RpcCallEvent} before reaching user
 * code. Exported so test stubs can construct events directly.
 */
export interface RawRpcCallEvent {
  caller: bigint
  callee: bigint
  method: string
  latencyMs: number
  statusKind: StatusKind
  statusMessage?: string | null
  requestBytes: number
  responseBytes: number
  direction: DirectionKind
  tsUnixMs: bigint
}

/**
 * Per-service caller + server-side nRPC counters at a point in
 * time. Element of `RpcMetricsSnapshot.services`. All `bigint`
 * fields are direct u64 counters; `inFlight` and `handlerInFlight`
 * are signed i64 to track concurrent calls without underflow.
 */
export interface ServiceMetrics {
  service: string
  // ---- caller-side ----
  callsTotal: bigint
  errorsNoRoute: bigint
  errorsTimeout: bigint
  errorsServer: bigint
  errorsTransport: bigint
  inFlight: number
  latencySumNs: bigint
  latencyCount: bigint
  /**
   * Cumulative histogram bucket counts; index `i` corresponds to
   * the substrate's `DEFAULT_LATENCY_BUCKETS_SECS[i]`. Last entry
   * is the `+Inf` bucket.
   */
  latencyBuckets: bigint[]
  // ---- server-side ----
  handlerInvocationsTotal: bigint
  handlerPanicsTotal: bigint
  handlerInFlight: number
  handlerDurationSumNs: bigint
  handlerDurationCount: bigint
  handlerDurationBuckets: bigint[]
  streamingChunksEmittedTotal: bigint
  streamingChunksDroppedTotal: bigint
  capabilityDeniedTotal: bigint
}

/**
 * Snapshot of the per-service nRPC metrics registry. Returned by
 * `TypedMeshRpc.metricsSnapshot`. Cheap — one DashMap iteration
 * on the substrate side. Safe to collect on every Prometheus
 * scrape.
 */
export interface RpcMetricsSnapshot {
  /**
   * One entry per service that has been called at least once
   * since the mesh was created. Sorted by service name.
   */
  services: ServiceMetrics[]
}

/**
 * Raw napi `ClientStreamCall` — minimal shape consumed by
 * `TypedClientStreamCall`. Caller pushes typed chunks via `send`
 * then awaits the terminal response with `finish`.
 */
export interface RawClientStreamCall {
  send(body: Buffer): Promise<void>
  finish(): Promise<Buffer>
  callId(): Promise<bigint>
  flowControlled(): Promise<boolean>
  close(): Promise<void>
}

/**
 * Raw napi `JsRequestStream` — minimal shape consumed by
 * `TypedRequestStream` server-side. Drain via `next()` until it
 * returns `null` (clean EOF) or throws on terminal error.
 *
 * The diagnostic getters (`callerOrigin`, `callId`, `deadlineNs`,
 * `headers`) are populated at handler-dispatch time and stable
 * for the lifetime of the stream.
 */
export interface RawRequestStream {
  next(): Promise<Buffer | null>
  readonly callerOrigin: bigint
  readonly callId: bigint
  readonly deadlineNs: bigint
  readonly headers: [string, Buffer][]
}

/**
 * Raw napi `DuplexCall` — combined send + receive surface. Use
 * `intoSplit` to separate into independent sink + stream halves.
 */
export interface RawDuplexCall {
  send(body: Buffer): Promise<void>
  finishSending(): Promise<void>
  next(): Promise<Buffer | null>
  intoSplit(): Promise<[RawDuplexSink, RawDuplexStream]>
  callId(): Promise<bigint>
  flowControlled(): Promise<boolean>
  close(): Promise<void>
}

/** Send-half of a `RawDuplexCall` after `intoSplit`. */
export interface RawDuplexSink {
  send(body: Buffer): Promise<void>
  finish(): Promise<void>
  callId(): Promise<bigint>
  flowControlled(): Promise<boolean>
  close(): Promise<void>
}

/** Receive-half of a `RawDuplexCall` after `intoSplit`. */
export interface RawDuplexStream {
  next(): Promise<Buffer | null>
  callId(): Promise<bigint>
  close(): Promise<void>
}

/**
 * Raw napi `JsResponseSink` — outbound side surfaced to streaming and
 * duplex server handlers.
 *
 * - `send` never waits: `true` if the chunk was queued, `false` if it
 *   was dropped (the per-call queue is full, or the call is gone).
 * - `sendWait` waits for queue room instead of dropping; it resolves
 *   `false` only once the call is gone. Use it when every chunk must
 *   arrive.
 *
 * Both copy `body` at the call, so the Buffer may be reused as soon as
 * `send` returns (or `sendWait` is called): a queued chunk is a snapshot,
 * not a view of the caller's memory. The upload `send`s of the
 * client-stream and duplex calls copy the same way.
 */
export interface RawResponseSink {
  send(body: Buffer): boolean
  sendWait(body: Buffer): Promise<boolean>
}

/** Raw napi `RpcStream` — minimal shape consumed by `TypedRpcStream`. */
export interface RawRpcStream {
  next(): Promise<Buffer | null>
  grant(n: number): Promise<void>
  flowControlled(): Promise<boolean>
  close(): Promise<void>
}

/** Module-level shape of the napi `_net` runtime exports. */
interface NativeBindings {
  MeshRpc: {
    fromMesh(mesh: object): RawMeshRpc
  }
  serviceSchemaFingerprint(descriptor: ServiceDescriptor): string | null
  ServiceValidator: {
    compile(service: string, descriptor: ServiceDescriptor): ServiceValidator
  }
}

// eslint-disable-next-line @typescript-eslint/no-require-imports
const native = require('./index') as NativeBindings

// Duck-typed message extractor — keeps the "any rejected value
// with a string `message`" contract uniform across the two
// modules. The TS source compiles this `import` to a `require`
// of the sibling `./errors.js`, which `prepublishOnly` emits
// alongside `mesh_rpc.js`.
import { extractMessage, handlerRan } from './errors'

// ============================================================================
// JSON codec.
//
// Default codec for typed wrappers. Matches the Rust SDK's
// Codec::Json. Encode failure (e.g. circular reference, BigInt
// in unsupported position) → throw RpcCodecError(direction='encode')
// BEFORE the call hits the wire. Decode failure on the reply
// surfaces as RpcCodecError(direction='decode').
// ============================================================================

const utf8 = new TextEncoder()
const utf8d = new TextDecoder('utf-8', { fatal: true })

function jsonEncode(value: unknown): Buffer {
  let json: string | undefined
  try {
    json = JSON.stringify(value)
  } catch (e) {
    throw new Error(`nrpc:codec_encode: ${extractMessage(e) || String(e)}`)
  }
  if (json === undefined) {
    // JSON.stringify(undefined) === undefined. nRPC expects bytes.
    throw new Error(
      'nrpc:codec_encode: top-level undefined cannot be serialized',
    )
  }
  return Buffer.from(utf8.encode(json))
}

function jsonDecode(buf: Buffer): unknown {
  try {
    return JSON.parse(utf8d.decode(buf))
  } catch (e) {
    throw new Error(`nrpc:codec_decode: ${extractMessage(e) || String(e)}`)
  }
}

// ============================================================================
// TypedMeshRpc — the user-facing typed wrapper class.
//
// Wraps a raw `MeshRpc` and provides:
//   - serve / call / callService          (typed)
//   - callStreaming                        (typed iterator)
//   - findServiceNodes                     (raw, no codec)
//
// Resilience helpers (callWithRetry / callWithHedge / breaker.call)
// land further down — they're separate so the user can mix-and-match.
// ============================================================================

/** A method the napi binding has and a hand-rolled test stub may not. */
function requireRaw<F>(method: F | undefined, name: string): F {
  if (method === undefined) {
    throw new Error(`nrpc:unsupported: this MeshRpc does not implement ${name}`)
  }
  return method
}

/**
 * Compile the schemas `descriptor` declares for `service` into a
 * {@link ServiceValidator}. Throws when it names a codec other than JSON,
 * or a schema is not one the validator will run: not a JSON Schema, one
 * that refers outside itself (a `$ref` to a URL or a file is never
 * fetched), or one whose `pattern` needs backtracking.
 */
export function compileServiceValidator(
  service: string,
  descriptor: ServiceDescriptor,
): ServiceValidator {
  return native.ServiceValidator.compile(service, descriptor)
}

const VIOLATION_MARKER = 'net-schema-violation:'
const CALLER_VIOLATION = new RegExp(
  `nrpc:codec_(encode|decode): ${VIOLATION_MARKER}(request|reply): ([\\s\\S]*)$`,
)
const PROVIDER_VIOLATION = new RegExp(
  `nrpc:server_error: status=0x(8002|8003) message=${VIOLATION_MARKER}(request|reply): ([\\s\\S]*)$`,
)

/**
 * The schema violation `err` reports, or `null` when it is some other
 * failure. It says who checked and which body failed:
 *
 * - `provider`: the node serving the call answered with status `0x8002`
 *   (it refused the request) or `0x8003` (its own reply broke its
 *   schema and was withheld). This needs no `validate` on the call.
 * - `caller`: this call's own `validate` found the mismatch.
 *
 * The status alone is not a violation: an application may use `0x8002`
 * for its own ends, so the marked body has to agree.
 */
export function schemaViolation(err: unknown): SchemaViolation | null {
  const message = extractMessage(err) || String(err)
  const provider = PROVIDER_VIOLATION.exec(message)
  if (provider) {
    const direction = provider[2] as 'request' | 'reply'
    const expected = direction === 'request' ? '8002' : '8003'
    return provider[1] === expected
      ? { side: 'provider', direction, detail: provider[3] }
      : null
  }
  const caller = CALLER_VIOLATION.exec(message)
  if (caller) {
    const direction = caller[2] as 'request' | 'reply'
    const expected = direction === 'request' ? 'encode' : 'decode'
    return caller[1] === expected
      ? { side: 'caller', direction, detail: caller[3] }
      : null
  }
  return null
}

/** The checks one call runs, and the options the native call takes. */
interface CallChecks {
  rawOpts: CallOptions | undefined
  request(body: Buffer): void
  reply(body: Buffer): void
}

const NO_CHECK = (): void => {}

/**
 * Split `validate` off a call's options. A check asked for in a direction
 * the validator has no schema for is refused here, before anything is
 * sent: passing every body would be the opposite of what was asked for.
 */
function callChecks(opts: CallOptions | undefined): CallChecks {
  const validation = opts?.validate
  if (!opts || !validation) {
    return { rawOpts: opts, request: NO_CHECK, reply: NO_CHECK }
  }
  const { validator, requests, replies } = validation
  for (const [wanted, held, direction] of [
    [requests, validator.checksRequests, 'request'],
    [replies, validator.checksReplies, 'reply'],
  ] as const) {
    if (wanted && !held) {
      throw new Error(
        `nrpc:validate_failed: \`${validator.service}\` declares no ${direction} schema to check against`,
      )
    }
  }
  const rawOpts: CallOptions = { ...opts }
  delete rawOpts.validate
  return {
    rawOpts,
    request: requests ? (body) => validator.checkRequest(body) : NO_CHECK,
    reply: replies ? (body) => validator.checkReply(body) : NO_CHECK,
  }
}

/**
 * Refuse `validate` on a call shape that does not run the checks. A call
 * that accepted the option and checked nothing would look validated to
 * whoever wrote it.
 */
function refuseValidation(opts: CallOptions | undefined, method: string): void {
  if (opts?.validate) {
    throw new Error(
      `nrpc:validate_failed: ${method} does not check bodies against a schema; ` +
        'remove `validate`, and check each item with the ServiceValidator',
    )
  }
}

/**
 * The schema fingerprint of `descriptor`: what a provider declaring it
 * announces, and what a caller can select providers on. `null` when it
 * declares neither a schema nor a codec. Whitespace and key order in the
 * schema text do not change it.
 */
export function serviceSchemaFingerprint(
  descriptor: ServiceDescriptor,
): string | null {
  return native.serviceSchemaFingerprint(descriptor)
}

/** Handler signature: receives the decoded request and returns a response. */
export type TypedHandler<Req = unknown, Resp = unknown> = (
  req: Req,
) => Resp | Promise<Resp>

export class TypedMeshRpc {
  private readonly _raw: RawMeshRpc

  /**
   * Build a TypedMeshRpc against a NetMesh. Cheap; returns a
   * new wrapper around an internal raw MeshRpc.
   */
  static fromMesh(mesh: object): TypedMeshRpc {
    return new TypedMeshRpc(native.MeshRpc.fromMesh(mesh))
  }

  /**
   * Build a TypedMeshRpc from an already-constructed raw MeshRpc.
   * Useful if you need the raw + typed surface side by side.
   */
  constructor(rawMeshRpc: RawMeshRpc) {
    this._raw = rawMeshRpc
  }

  /** Underlying raw `MeshRpc` for users who want the Buffer-level surface. */
  get raw(): RawMeshRpc {
    return this._raw
  }

  /**
   * Register a typed handler. The handler receives a decoded
   * `Req` and returns a `Resp` (or a Promise of one). JSON
   * encode/decode happens at the binding boundary; encode
   * failure inside the handler surfaces to the caller as
   * `RpcServerError(status=0x0006 Internal)`.
   *
   * Pass `opts.validate` to check bodies against the description this
   * node declared for the service ({@link describeService}, which must
   * come first): each request before the handler runs, each reply before
   * it is sent. A request that fails is answered with status `0x8002`
   * and the handler does not run; a reply that fails is withheld and
   * answered with `0x8003`. Throws, registering nothing, when the
   * service is not described, its description names a codec other than
   * JSON, or it has no schema for a direction asked for.
   */
  serve<Req = unknown, Resp = unknown>(
    service: string,
    handler: TypedHandler<Req, Resp>,
    opts?: ServeOptions,
  ): ServeHandle {
    const bridge = async (reqBuf: Buffer): Promise<Buffer> => {
      // Decode failures on the request surface to the caller as
      // a canonical typed-bad-request: the Rust binding maps any
      // promise rejection whose message starts with
      // `nrpc:app_error:0x<code>:<body>` to
      // RpcHandlerError::Application { code, message: body },
      // which the fold emits as RpcStatus::Application(code).
      // Status 0x8000 == NRPC_TYPED_BAD_REQUEST per the cross-
      // binding contract pinned in
      // `tests/cross_lang_nrpc/golden_vectors.json`.
      let req: Req
      try {
        req = jsonDecode(reqBuf) as Req
      } catch (e) {
        const body = JSON.stringify({
          error: 'invalid_request',
          detail: extractMessage(e) || String(e),
        })
        throw appError(0x8000, body)
      }
      const resp = await handler(req)
      return jsonEncode(resp)
    }
    const validate = opts?.validate
    if (validate && (validate.requests || validate.replies)) {
      return requireRaw(this._raw.serveValidated, 'serveValidated').call(
        this._raw,
        service,
        validate.requests === true,
        validate.replies === true,
        bridge,
      )
    }
    return this._raw.serve(service, bridge)
  }

  /**
   * Direct-addressed typed call. Encodes `req` as JSON, calls,
   * decodes the response.
   *
   * **Rejects with a plain `Error` carrying an `nrpc:<kind>:`
   * prefix, not a typed `RpcError`** — call `classifyError(e)`
   * from `@net-mesh/core/errors` at the catch site to get the
   * subclass. See the convention note at the top of this module
   * for why the typing happens in the consumer's module context
   * rather than here. This said "throws an `RpcError` subclass",
   * which is what the mapping produces, not what this method
   * does: callers who believed it found `err.name === 'Error'`
   * and `err.status === undefined`.
   *
   * Pass `opts.signal` (AbortSignal) for caller-driven
   * cancellation. The wrapper mints a cancel token via the raw
   * binding's `reserveCancelToken()`, attaches an abort listener,
   * and lets the abort fire `cancelCall(token)` to drop the in-
   * flight call (CANCEL fires on the wire, the call rejects with
   * `nrpc:cancelled:`).
   */
  async call<Req = unknown, Resp = unknown>(
    targetNodeId: bigint,
    service: string,
    req: Req,
    opts?: CallOptions,
  ): Promise<Resp> {
    const reqBuf = jsonEncode(req)
    const checks = callChecks(opts)
    checks.request(reqBuf)
    const { rawOpts, detach } = wireAbortSignal(this._raw, checks.rawOpts)
    try {
      const respBuf = await this._raw.call(
        targetNodeId,
        service,
        reqBuf,
        rawOpts,
      )
      checks.reply(respBuf)
      return jsonDecode(respBuf) as Resp
    } finally {
      detach()
    }
  }

  /**
   * Service-discovery typed call. Resolves `service` against the
   * local capability index, picks a target per the routing
   * policy, calls. Same error convention as {@link call}: a
   * prefixed plain `Error`, classified by the caller.
   */
  async callService<Req = unknown, Resp = unknown>(
    service: string,
    req: Req,
    opts?: CallOptions,
  ): Promise<Resp> {
    const reqBuf = jsonEncode(req)
    const checks = callChecks(opts)
    checks.request(reqBuf)
    const { rawOpts, detach } = wireAbortSignal(this._raw, checks.rawOpts)
    try {
      const respBuf = await this._raw.callService(service, reqBuf, rawOpts)
      checks.reply(respBuf)
      return jsonDecode(respBuf) as Resp
    } finally {
      detach()
    }
  }

  /**
   * Open a typed streaming call. Returns a `TypedRpcStream` that
   * yields decoded `Resp` values per `next()` until EOF.
   */
  async callStreaming<Req = unknown, Resp = unknown>(
    targetNodeId: bigint,
    service: string,
    req: Req,
    opts?: CallOptions,
  ): Promise<TypedRpcStream<Resp>> {
    const reqBuf = jsonEncode(req)
    // Route through `wireAbortSignal` like every other call shape.
    // These two passed the JS `AbortSignal` object straight into the
    // raw napi options, which do not know it: no cancel token was
    // reserved and no listener called `cancelCall`, so aborting a
    // server-streaming call did nothing at all.
    const checks = callChecks(opts)
    checks.request(reqBuf)
    const { rawOpts, detach } = wireAbortSignal(this._raw, checks.rawOpts)
    try {
      const inner = await this._raw.callStreaming(
        targetNodeId,
        service,
        reqBuf,
        rawOpts,
      )
      // Hand the detach to the stream so the listener's lifetime ends
      // at EOF/close/error rather than leaking for the life of the
      // signal — a reused `AbortSignal` would otherwise accumulate one
      // handler per call.
      return new TypedRpcStream<Resp>(inner, detach, checks.reply)
    } catch (err) {
      detach()
      throw err
    }
  }

  /**
   * Capability-routed typed streaming call. Mirrors `callService`
   * for target resolution + cap-auth gate; mirrors `callStreaming`
   * for the chunk-iterator return shape.
   *
   * Use this for streaming tool invocations: `callToolStreaming`
   * builds on top.
   */
  async callServiceStreaming<Req = unknown, Resp = unknown>(
    service: string,
    req: Req,
    opts?: CallOptions,
  ): Promise<TypedRpcStream<Resp>> {
    if (this._raw.callServiceStreaming === undefined) {
      throw new Error(
        'TypedMeshRpc.callServiceStreaming: the underlying raw binding ' +
          "does not expose `callServiceStreaming`. Rebuild the native " +
          'addon against a version that supports streaming tool calls.',
      )
    }
    const reqBuf = jsonEncode(req)
    const checks = callChecks(opts)
    checks.request(reqBuf)
    const { rawOpts, detach } = wireAbortSignal(this._raw, checks.rawOpts)
    try {
      const inner = await this._raw.callServiceStreaming(
        service,
        reqBuf,
        rawOpts,
      )
      return new TypedRpcStream<Resp>(inner, detach, checks.reply)
    } catch (err) {
      detach()
      throw err
    }
  }

  /** Pass-through to `MeshRpc.findServiceNodes`. */
  findServiceNodes(service: string): bigint[] {
    return this._raw.findServiceNodes(service)
  }

  /**
   * A {@link ServiceValidator} compiled from what `nodeId` announced
   * about its `service`, to pass as `validate.validator` on calls to it.
   * Compile it once and keep it.
   *
   * Throws when that node is not known to announce the service, or when
   * what is held of its description is not whole yet (a schema travels
   * apart from the service's own entry): checking against half a
   * description would pass bodies the whole one rejects.
   */
  serviceValidator(nodeId: bigint, service: string): ServiceValidator {
    return requireRaw(this._raw.serviceValidator, 'serviceValidator').call(
      this._raw,
      nodeId,
      service,
    )
  }

  /**
   * Declare what `service` says about itself: its request and response
   * schemas, its codec and a contract version. A peer that discovers the
   * service can then read them without sharing this provider's types.
   *
   * The description is announced for as long as the service is served
   * publicly, until `close()` on the returned handle or the mesh's
   * `shutdown()`. Describing and serving are independent, and either may
   * come first. Handlers registered through {@link TypedMeshRpc.serve}
   * speak JSON, so `codec` defaults to `'json'` here.
   *
   * ```ts
   * const description = rpc.describeService('summarize', {
   *   outputSchema: JSON.stringify({ type: 'object', properties: { summary: { type: 'string' } } }),
   *   contract: '2',
   * })
   * const serving = rpc.serve('summarize', handler)
   * ```
   *
   * Throws `nrpc:describe_failed` when the description is malformed or
   * over a limit, the service is already described, or this node's
   * announcement with it would be refused.
   */
  describeService(
    service: string,
    descriptor: ServiceDescriptor,
  ): ServiceDescription {
    return requireRaw(this._raw.describeService, 'describeService').call(
      this._raw,
      service,
      { codec: 'json', ...descriptor },
    )
  }

  /**
   * What `nodeId` announces about its `service`, or `null` when it is not
   * known to announce the service at all. A service announced with no
   * description has every field unset.
   *
   * A claim, not a guarantee: validate what a provider actually sends.
   */
  serviceDescriptor(nodeId: bigint, service: string): AnnouncedService | null {
    return requireRaw(this._raw.serviceDescriptor, 'serviceDescriptor').call(
      this._raw,
      nodeId,
      service,
    )
  }

  /**
   * What each provider of `service` announces about it, by node id.
   * Providers that disagree are reported as they are, never merged.
   */
  serviceDescriptors(service: string): ProviderService[] {
    return requireRaw(this._raw.serviceDescriptors, 'serviceDescriptors').call(
      this._raw,
      service,
    )
  }

  /** Every service `nodeId` announces, by name, with what each declares. */
  nodeServices(nodeId: bigint): NamedService[] {
    return requireRaw(this._raw.nodeServices, 'nodeServices').call(
      this._raw,
      nodeId,
    )
  }

  // ---- client-streaming (S2-B1) -------------------------------------------

  /**
   * Open a typed client-streaming call. Returns a
   * `TypedClientStreamCall<Req, Resp>` — push each request via
   * `send(value)`, then `finish()` to drain the terminal
   * response.
   *
   * Cancellation (v3 / C-A1): `opts.signal` is wired end-to-end
   * via the same `wireAbortSignal` helper unary calls use.
   * `signal.aborted` triggers the substrate's
   * `MeshNode::cancel(token)`, which drops the pending
   * client-stream entry — the next `send()` / `finish()` observes
   * a stream-closed error within bounded time, and the call's
   * Drop emits CANCEL on the wire. Invoking `typedCall.close()`
   * explicitly is still supported as the imperative cancel
   * surface.
   */
  async callClientStream<Req = unknown, Resp = unknown>(
    targetNodeId: bigint,
    service: string,
    opts?: CallOptions,
  ): Promise<TypedClientStreamCall<Req, Resp>> {
    refuseValidation(opts, 'callClientStream')
    const { rawOpts, detach } = wireAbortSignal(this._raw, opts)
    try {
      const rawCall = await this._raw.callClientStream(
        targetNodeId,
        service,
        rawOpts,
      )
      return new TypedClientStreamCall<Req, Resp>(rawCall, detach)
    } catch (err) {
      detach()
      throw err
    }
  }

  /**
   * Register a typed client-streaming handler. The handler
   * receives a `TypedRequestStream<Req>` (auto-decodes each
   * inbound chunk to `Req`) and returns the terminal response
   * `Resp` (encoded back to JSON before reaching the caller).
   *
   * Decode failure on a chunk surfaces from `stream.next()` as
   * `nrpc:codec_decode:` — the handler may catch it (e.g. skip
   * the bad chunk) or let it propagate. Letting it propagate
   * surfaces to the caller as `RpcServerError(Internal)`; the
   * handler may instead wrap it with `appError(NRPC_TYPED_BAD_REQUEST,
   * ...)` to signal a typed bad-request status code.
   */
  serveClientStream<Req = unknown, Resp = unknown>(
    service: string,
    handler: (stream: TypedRequestStream<Req>) => Promise<Resp>,
  ): ServeHandle {
    return this._raw.serveClientStream(
      service,
      async (rawStream: RawRequestStream): Promise<Buffer> => {
        const typedStream = new TypedRequestStream<Req>(rawStream)
        const resp = await handler(typedStream)
        return jsonEncode(resp)
      },
    )
  }

  // ---- duplex (S2-B2) ----------------------------------------------------

  /**
   * Open a typed duplex call. Returns a `TypedDuplexCall<Req,
   * Resp>` — push typed requests via `send`, pull typed responses
   * via `next` (or `for await`), or `intoSplit` to separate the
   * halves for the encoder-task / decoder-task pattern.
   *
   * Cancellation (v3 / C-A1): `opts.signal` is wired through to
   * the substrate's cancel-token primitive — same pattern as
   * `callClientStream`. Aborting the signal drops both halves
   * cleanly; the receive side observes EOF on its next pull and
   * Drop emits CANCEL on the wire. `typedCall.close()` is still
   * supported as the imperative cancel surface.
   */
  async callDuplex<Req = unknown, Resp = unknown>(
    targetNodeId: bigint,
    service: string,
    opts?: CallOptions,
  ): Promise<TypedDuplexCall<Req, Resp>> {
    refuseValidation(opts, 'callDuplex')
    const { rawOpts, detach } = wireAbortSignal(this._raw, opts)
    try {
      const rawCall = await this._raw.callDuplex(
        targetNodeId,
        service,
        rawOpts,
      )
      return new TypedDuplexCall<Req, Resp>(rawCall, detach)
    } catch (err) {
      detach()
      throw err
    }
  }

  /**
   * Register a typed duplex handler. The user signature is
   * `(stream: TypedRequestStream<Req>, sink: TypedResponseSink<Resp>) => Promise<void>`
   * — the wrapper destructures the napi-side `[stream, sink]`
   * tuple internally so the user handler never sees the array
   * form. Handler return is `void`; the substrate emits the
   * terminal frame automatically. To surface a typed Application
   * status, throw `appError(code, body)` from the handler.
   */
  /**
   * Register a typed server-streaming handler. The user signature
   * is `(req: Req, sink: TypedResponseSink<Resp>) => Promise<void>`
   * — the wrapper decodes the request, calls the handler, and
   * resolves to a sentinel Buffer the substrate discards. To
   * surface a typed Application status, throw `appError(code,
   * body)` from the handler.
   *
   * Used by `serveToolStreaming` in tool.ts to expose ToolEvent-
   * emitting handlers.
   */
  serveStreaming<Req = unknown, Resp = unknown>(
    service: string,
    handler: (req: Req, sink: TypedResponseSink<Resp>) => Promise<void>,
    opts?: ServeOptions,
  ): ServeHandle {
    if (this._raw.serveStreaming === undefined) {
      throw new Error(
        'TypedMeshRpc.serveStreaming: the underlying raw binding ' +
          "does not expose `serveStreaming`. Rebuild the native " +
          'addon against a version that supports streaming-serve.',
      )
    }
    const bridge = async ([rawReq, rawSink]: [
      Buffer,
      RawResponseSink,
    ]): Promise<Buffer> => {
      const req = jsonDecode(rawReq) as Req
      const typedSink = new TypedResponseSink<Resp>(rawSink)
      await handler(req, typedSink)
      return DUPLEX_TERMINAL_SENTINEL
    }
    // With `opts.validate`, the request is checked before the handler
    // runs and every item before it is queued, against the description
    // this node declared (the response schema describes one item). The
    // first item that fails is withheld with every item after it
    // (`sink.send` reports `false`), and the stream ends with status
    // `0x8003`.
    const validate = opts?.validate
    if (validate && (validate.requests || validate.replies)) {
      return requireRaw(
        this._raw.serveStreamingValidated,
        'serveStreamingValidated',
      ).call(
        this._raw,
        service,
        validate.requests === true,
        validate.replies === true,
        bridge,
      )
    }
    return this._raw.serveStreaming(service, bridge)
  }

  serveDuplex<Req = unknown, Resp = unknown>(
    service: string,
    handler: (
      stream: TypedRequestStream<Req>,
      sink: TypedResponseSink<Resp>,
    ) => Promise<void>,
  ): ServeHandle {
    return this._raw.serveDuplex(
      service,
      async ([rawStream, rawSink]: [
        RawRequestStream,
        RawResponseSink,
      ]): Promise<Buffer> => {
        const typedStream = new TypedRequestStream<Req>(rawStream)
        const typedSink = new TypedResponseSink<Resp>(rawSink)
        await handler(typedStream, typedSink)
        // The napi side discards the terminal Buffer for duplex
        // handlers (only the Ok/Err outcome matters — see
        // NodeDuplexRpcHandler at bindings/node/src/mesh_rpc.rs).
        // Return an empty Buffer so the JS signature is satisfied.
        return DUPLEX_TERMINAL_SENTINEL
      },
    )
  }

  // ---- observer + metrics (S2-B3) ----------------------------------------

  /**
   * Install (pass a handler) or clear (pass `null`) the caller-side
   * nRPC observer. The handler fires once per completed outbound
   * RPC with a decoded {@link RpcCallEvent} — the tagged
   * `status` discriminator is reconstructed from the napi POD's
   * flat `statusKind` / `statusMessage` fields.
   *
   * **Callback contract (locked decision #1).** The handler fires
   * synchronously from the substrate's dispatch path via a TSFN in
   * `NonBlocking` mode — if the Node event loop is wedged, events
   * are **dropped**, not buffered. Callbacks must therefore be
   * cheap: push into a queue or ring buffer for slow consumers;
   * do not do work inline. A bounded-mpsc + drop-counter layer is
   * a deliberate post-v1 follow-up.
   *
   * **Mid-call swap.** The substrate uses `ArcSwap` for the
   * observer slot, so swaps are atomic — but a swap mid-call
   * means some events fire against the old handler, some against
   * the new. Set the observer once at startup for clean
   * semantics.
   *
   * v1 only emits `direction === 'outbound'` events; the
   * server-side `'inbound'` hook is a planned follow-up.
   */
  setObserver(handler: ((evt: RpcCallEvent) => void) | null): void {
    if (handler === null) {
      this._raw.setObserver(null)
      return
    }
    // Normalize the napi POD's flat `statusKind` / `statusMessage`
    // into the TS-idiomatic tagged `RpcCallStatus` discriminator
    // before reaching user code.
    //
    // Isolated (NCALL-03): the observer is telemetry, dispatched from a
    // native threadsafe function. A synchronous throw escaping into it
    // becomes `napi_fatal_exception` — an `uncaughtException` that ends
    // the process by default — and an `async` observer's rejected
    // Promise became an unhandled rejection, which ends it too under
    // `--unhandled-rejections=throw`. Both now go to a non-throwing
    // process warning instead.
    this._raw.setObserver((raw: RawRpcCallEvent) => {
      callObserverIsolated(() => handler(rawEventToTyped(raw)))
    })
  }

  /**
   * Snapshot the per-service nRPC metrics registry. Cheap — one
   * DashMap iteration on the substrate side. Safe to collect on
   * every Prometheus scrape. The returned object is a plain POD
   * (no class wrapping); read fields directly or feed into your
   * own exporter.
   */
  metricsSnapshot(): RpcMetricsSnapshot {
    return this._raw.metricsSnapshot()
  }

  // ---- resilience helpers --------------------------------------------------

  /**
   * Direct-addressed typed call with retry. See {@link RetryPolicy}.
   */
  async callWithRetry<Req = unknown, Resp = unknown>(
    targetNodeId: bigint,
    service: string,
    req: Req,
    opts: CallOptions | undefined,
    policy: RetryPolicy,
  ): Promise<Resp> {
    // Encode once and reuse across attempts (matches the Rust
    // SDK's call_typed_with_retry contract).
    const reqBuf = jsonEncode(req)
    // `opts.validate` applies here as on a plain call. The request is
    // checked once, before the first attempt: one that fails is not sent,
    // and is not retried. The reply that ends the retries is checked
    // before it is returned.
    const checks = callChecks(opts)
    checks.request(reqBuf)
    const respBuf = await runRetry(policy, async () => {
      return await this._raw.call(
        targetNodeId,
        service,
        reqBuf,
        checks.rawOpts,
      )
    })
    checks.reply(respBuf)
    return jsonDecode(respBuf) as Resp
  }

  /**
   * Hedge typed call across the listed targets. First reply
   * (Ok or Err) wins; if every target fails, the surfaced error
   * is the primary's (target index 0) for stable diagnostics.
   *
   * The calls still out when one answers are cancelled, unless `opts`
   * carries a `cancelToken`: the caller's token stays the caller's.
   */
  async callWithHedgeTo<Req = unknown, Resp = unknown>(
    targets: bigint[],
    service: string,
    req: Req,
    opts: CallOptions | undefined,
    policy: HedgePolicy,
  ): Promise<Resp> {
    const reqBuf = jsonEncode(req)
    // `opts.validate` applies here as on a plain call: the request is
    // checked before any target is called, and the winning reply before
    // it is returned.
    const checks = callChecks(opts)
    checks.request(reqBuf)
    const raw = this._raw
    const respBuf = await runHedge(policy, targets, (targetId, onLost) => {
      let rawOpts = checks.rawOpts
      // A hand-rolled test stub may not have the cancel methods.
      if (
        onLost !== undefined &&
        rawOpts?.cancelToken === undefined &&
        typeof raw.reserveCancelToken === 'function'
      ) {
        const cancelToken = raw.reserveCancelToken()
        rawOpts = { ...rawOpts, cancelToken }
        onLost(() => raw.cancelCall(cancelToken))
      }
      return raw.call(targetId, service, reqBuf, rawOpts)
    })
    checks.reply(respBuf)
    return jsonDecode(respBuf) as Resp
  }
}

// ============================================================================
// TypedRpcStream — typed wrapper around the raw RpcStream.
// ============================================================================

export class TypedRpcStream<Resp = unknown> implements AsyncIterable<Resp> {
  private readonly _raw: RawRpcStream
  private _done: boolean
  /**
   * Abort-listener teardown transferred in from `wireAbortSignal`.
   * Run once the stream can no longer be cancelled — EOF, close, or a
   * decode error — so a reused `AbortSignal` does not accumulate a
   * handler per call.
   */
  private readonly _detach: () => void
  /**
   * The call's reply check (`validate.replies`), run on each item before
   * it is decoded. A no-op unless the call asked for it.
   */
  private readonly _check: (item: Buffer) => void

  constructor(
    rawRpcStream: RawRpcStream,
    detach: () => void = () => {},
    check: (item: Buffer) => void = () => {},
  ) {
    this._raw = rawRpcStream
    this._done = false
    this._detach = detach
    this._check = check
  }

  /** Run the abort-listener teardown exactly once. */
  private _finish(): void {
    if (!this._done) return
    this._detach()
  }

  /**
   * Pull the next decoded value. Returns `null` on clean EOF.
   * Throws `RpcCodecError(direction='decode')` if a chunk fails
   * to decode (terminates the stream — the underlying CANCEL is
   * fired by the raw RpcStream's drop).
   */
  async next(): Promise<Resp | null> {
    if (this._done) return null
    let buf: Buffer | null
    try {
      buf = await this._raw.next()
    } catch (e) {
      this._done = true
      this._finish()
      throw e // user catch site classifies via classifyError
    }
    if (buf === null || buf === undefined) {
      this._done = true
      this._finish()
      return null
    }
    try {
      // An item that breaks the declared schema ends the stream the same
      // way one that cannot be decoded does: it is thrown in the item's
      // place, and what follows it is not the stream that was declared.
      this._check(buf)
      return jsonDecode(buf) as Resp
    } catch (e) {
      this._done = true
      // Close the underlying stream so the server's handler
      // observes CANCEL — no point keeping a stream open whose
      // subsequent chunks we can't decode.
      try {
        await this._raw.close()
      } catch {
        /* swallow — best-effort */
      }
      this._finish()
      throw e
    }
  }

  /** Async iterator support: `for await (const chunk of stream) { ... }`. */
  async *[Symbol.asyncIterator](): AsyncIterator<Resp> {
    while (true) {
      const value = await this.next()
      if (value === null) return
      yield value
    }
  }

  /** Grant `n` flow-control credits to the server pump. */
  async grant(n: number): Promise<void> {
    await this._raw.grant(n)
  }

  /** `true` if the call set `streamWindowInitial`. */
  async flowControlled(): Promise<boolean> {
    return await this._raw.flowControlled()
  }

  /** Close the stream; emits CANCEL to the server. Idempotent. */
  async close(): Promise<void> {
    this._done = true
    try {
      await this._raw.close()
    } catch {
      /* swallow — best-effort */
    }
    this._finish()
  }
}

// ============================================================================
// TypedClientStreamCall + TypedRequestStream (S2-B1).
//
// Client-streaming: caller pushes typed Reqs via `send`, then
// `finish` awaits a single terminal Resp.
//
// Server-side handler shape mirrors the unary `serve`'s decode
// boundary — chunks decode lazily inside `TypedRequestStream.next`
// so a single malformed chunk doesn't poison the entire stream
// (the handler can catch and skip).
//
// Cancellation contract (locked decision #2): v1 supports
// `close()`-only cancellation. AbortSignal / cancel-token wiring
// across streaming shapes is a deliberate post-v1 follow-up.
// ============================================================================

/**
 * Typed client-streaming call handle. Push typed requests via
 * `send`, then await the terminal response with `finish`. Drop
 * / `close` fires CANCEL via the underlying raw call's drop.
 */
export class TypedClientStreamCall<Req = unknown, Resp = unknown> {
  private readonly _raw: RawClientStreamCall
  private readonly _detachSignal: () => void

  /**
   * `detachSignal` is the cleanup function returned by
   * `wireAbortSignal`. Run on `close()` (or on call resolution
   * via `finish()`) so the AbortSignal listener doesn't outlive
   * the call.
   */
  constructor(
    rawCall: RawClientStreamCall,
    detachSignal: () => void = () => {},
  ) {
    this._raw = rawCall
    this._detachSignal = detachSignal
  }

  /** Underlying raw call for users who want the Buffer-level surface. */
  get raw(): RawClientStreamCall {
    return this._raw
  }

  /**
   * Encode `value` as JSON and push it as one request chunk.
   * Throws `nrpc:codec_encode:` if encoding fails (the chunk is
   * NOT sent in that case).
   */
  async send(value: Req): Promise<void> {
    const buf = jsonEncode(value)
    await this._raw.send(buf)
  }

  /**
   * Close the upload direction and await the terminal response.
   * Consumes the call — subsequent `send` / `finish` throw
   * `stream_closed`. Decode failure on the terminal Buffer
   * surfaces as `nrpc:codec_decode:`.
   */
  async finish(): Promise<Resp> {
    try {
      const buf = await this._raw.finish()
      return jsonDecode(buf) as Resp
    } finally {
      this._detachSignal()
    }
  }

  /** Server-assigned `call_id`. */
  async callId(): Promise<bigint> {
    return await this._raw.callId()
  }

  /** `true` if the call was opened with `requestWindowInitial`. */
  async flowControlled(): Promise<boolean> {
    return await this._raw.flowControlled()
  }

  /**
   * Close without finishing. Fires CANCEL on the wire if the
   * initial REQUEST has flown. Idempotent. A concurrent in-flight
   * `send()` awaiting flow-control credit observes `stream_closed`.
   *
   * Detaches the `AbortSignal` listener (if one was wired by
   * `TypedMeshRpc.callClientStream(opts.signal)`) so the
   * signal can be reused for a subsequent call.
   */
  async close(): Promise<void> {
    this._detachSignal()
    try {
      await this._raw.close()
    } catch {
      /* swallow — best-effort */
    }
  }
}

/**
 * Typed inbound request stream surfaced to client-streaming +
 * duplex server handlers. Drain via `next()` until it returns
 * `null` (clean EOF) or implements `AsyncIterable<Req>` for
 * `for await (const req of stream)` style.
 *
 * Decode failure on a chunk surfaces as `nrpc:codec_decode:` —
 * the handler may catch and skip, or let it propagate to abort
 * the call. The underlying raw stream is closed on decode
 * failure so subsequent `next()` returns `null`.
 */
export class TypedRequestStream<Req = unknown>
  implements AsyncIterable<Req>
{
  private readonly _raw: RawRequestStream
  private _done: boolean

  constructor(rawStream: RawRequestStream) {
    this._raw = rawStream
    this._done = false
  }

  /** Underlying raw stream for users who need the Buffer-level surface. */
  get raw(): RawRequestStream {
    return this._raw
  }

  /** Caller's peer origin hash (`0n` on the loopback fast path). */
  get callerOrigin(): bigint {
    return this._raw.callerOrigin
  }

  /** Server-assigned `call_id`. */
  get callId(): bigint {
    return this._raw.callId
  }

  /**
   * Caller's declared deadline as a Unix-nanoseconds absolute
   * timestamp. `0n` means no deadline was declared.
   */
  get deadlineNs(): bigint {
    return this._raw.deadlineNs
  }

  /**
   * Initial-REQUEST headers carried by the caller. Each entry is
   * `[name, value]` with `name` lowercase.
   */
  get headers(): [string, Buffer][] {
    return this._raw.headers
  }

  /**
   * Pull the next decoded request. Returns `null` on clean EOF.
   * Throws `nrpc:codec_decode:` on decode failure (the underlying
   * raw stream is marked closed; subsequent `next()` returns
   * `null`).
   */
  async next(): Promise<Req | null> {
    if (this._done) return null
    let buf: Buffer | null
    try {
      buf = await this._raw.next()
    } catch (e) {
      this._done = true
      throw e
    }
    if (buf === null || buf === undefined) {
      this._done = true
      return null
    }
    try {
      return jsonDecode(buf) as Req
    } catch (e) {
      // Mark done so subsequent next() returns null — refuse to
      // continue draining a stream whose framing is broken.
      this._done = true
      throw e
    }
  }

  /** Async iterator support: `for await (const req of stream) { ... }`. */
  async *[Symbol.asyncIterator](): AsyncIterator<Req> {
    while (true) {
      const value = await this.next()
      if (value === null) return
      yield value
    }
  }
}

// ============================================================================
// TypedDuplexCall + TypedDuplexSink + TypedDuplexStream +
// TypedResponseSink (S2-B2).
//
// Duplex: caller pushes Reqs and pulls Resps concurrently on a
// single call. `intoSplit` separates the halves for the encoder-
// task / decoder-task pattern where each half lives in its own
// async task.
//
// Cancellation contract (locked decision #2): v1 `.close()`-only,
// same as client-streaming.
// ============================================================================

/**
 * Constant sentinel returned by the duplex serve-handler shim.
 * The napi `NodeDuplexRpcHandler` discards the terminal Buffer
 * (only the Ok/Err outcome matters for duplex), so a stable
 * empty Buffer is enough.
 */
const DUPLEX_TERMINAL_SENTINEL = Buffer.alloc(0)

/**
 * Typed duplex call handle. Push typed requests via `send`,
 * pull typed responses via `next` or `for await`, or call
 * `intoSplit` to peel off independent sink + stream halves.
 *
 * After `intoSplit` returns, this call is "consumed" — calling
 * `send` / `finishSending` / `next` / `close` on it throws.
 */
export class TypedDuplexCall<Req = unknown, Resp = unknown>
  implements AsyncIterable<Resp>
{
  private readonly _raw: RawDuplexCall
  private _done: boolean
  private readonly _detachSignal: () => void

  /**
   * `detachSignal` is the cleanup function returned by
   * `wireAbortSignal`. Run on `close()` (or transferred to one
   * of the split halves on `intoSplit`) so the AbortSignal
   * listener doesn't outlive the call.
   */
  constructor(
    rawCall: RawDuplexCall,
    detachSignal: () => void = () => {},
  ) {
    this._raw = rawCall
    this._done = false
    this._detachSignal = detachSignal
  }

  /** Underlying raw call for users who want the Buffer-level surface. */
  get raw(): RawDuplexCall {
    return this._raw
  }

  /** Encode + push one request chunk. */
  async send(value: Req): Promise<void> {
    const buf = jsonEncode(value)
    await this._raw.send(buf)
  }

  /** Close the upload direction (emit REQUEST_END). */
  async finishSending(): Promise<void> {
    await this._raw.finishSending()
  }

  /**
   * Pull the next decoded response. Returns `null` on clean EOF.
   * Decode failure throws `nrpc:codec_decode:` and closes the
   * underlying duplex call — subsequent `next()` returns `null`.
   */
  async next(): Promise<Resp | null> {
    if (this._done) return null
    let buf: Buffer | null
    try {
      buf = await this._raw.next()
    } catch (e) {
      this._done = true
      throw e
    }
    if (buf === null || buf === undefined) {
      this._done = true
      return null
    }
    try {
      return jsonDecode(buf) as Resp
    } catch (e) {
      this._done = true
      try {
        await this._raw.close()
      } catch {
        /* swallow — best-effort */
      }
      throw e
    }
  }

  /** Async iterator support over the response stream. */
  async *[Symbol.asyncIterator](): AsyncIterator<Resp> {
    while (true) {
      const value = await this.next()
      if (value === null) return
      yield value
    }
  }

  /**
   * Split the duplex into independent typed sink + stream halves.
   * After return, this `TypedDuplexCall` is consumed — subsequent
   * `send` / `finishSending` / `next` throw `stream_closed`.
   * CANCEL fires only when BOTH split halves drop without
   * observing the response stream's terminal frame.
   *
   * The AbortSignal listener (if one was wired) transfers to the
   * sink half — the sink is the half that issues the upload,
   * which is typically dropped first. Wherever the listener
   * ends up, it stays attached until that half's `close()` runs;
   * the stream half can still observe cancel-mid-flight via the
   * substrate's cancel-token primitive even if the sink half's
   * listener has already detached.
   */
  async intoSplit(): Promise<
    [TypedDuplexSink<Req>, TypedDuplexStream<Resp>]
  > {
    const [rawSink, rawStream] = await this._raw.intoSplit()
    this._done = true
    return [
      new TypedDuplexSink<Req>(rawSink, this._detachSignal),
      new TypedDuplexStream<Resp>(rawStream),
    ]
  }

  /** Server-assigned `call_id`. */
  async callId(): Promise<bigint> {
    return await this._raw.callId()
  }

  /**
   * `true` if the call was opened with non-`None`
   * `requestWindowInitial`. Reports the UPLOAD-direction
   * flow-control state.
   */
  async flowControlled(): Promise<boolean> {
    return await this._raw.flowControlled()
  }

  /**
   * Close without observing the response terminator. Fires
   * CANCEL on the wire. Idempotent. Concurrent in-flight
   * `send()` awaiting credit observes `stream_closed`.
   *
   * Detaches the `AbortSignal` listener (if one was wired by
   * `TypedMeshRpc.callDuplex(opts.signal)`) so the signal can
   * be reused for a subsequent call.
   */
  async close(): Promise<void> {
    this._done = true
    this._detachSignal()
    try {
      await this._raw.close()
    } catch {
      /* swallow — best-effort */
    }
  }
}

/** Send-half of a typed duplex call after `intoSplit`. */
export class TypedDuplexSink<Req = unknown> {
  private readonly _raw: RawDuplexSink
  private readonly _detachSignal: () => void

  constructor(
    rawSink: RawDuplexSink,
    detachSignal: () => void = () => {},
  ) {
    this._raw = rawSink
    this._detachSignal = detachSignal
  }

  /** Underlying raw sink for Buffer-level access. */
  get raw(): RawDuplexSink {
    return this._raw
  }

  /** Encode + push one request chunk. */
  async send(value: Req): Promise<void> {
    const buf = jsonEncode(value)
    await this._raw.send(buf)
  }

  /** Close the upload direction (emit REQUEST_END). */
  async finish(): Promise<void> {
    await this._raw.finish()
  }

  /** Server-assigned `call_id`. */
  async callId(): Promise<bigint> {
    return await this._raw.callId()
  }

  /** `true` if the call was opened with `requestWindowInitial`. */
  async flowControlled(): Promise<boolean> {
    return await this._raw.flowControlled()
  }

  /**
   * Close without emitting REQUEST_END. Idempotent. Concurrent
   * in-flight `send()` awaiting credit observes `stream_closed`.
   *
   * Detaches the AbortSignal listener (if one was transferred from
   * the parent `TypedDuplexCall` via `intoSplit`).
   */
  async close(): Promise<void> {
    this._detachSignal()
    try {
      await this._raw.close()
    } catch {
      /* swallow — best-effort */
    }
  }
}

/** Receive-half of a typed duplex call after `intoSplit`. */
export class TypedDuplexStream<Resp = unknown>
  implements AsyncIterable<Resp>
{
  private readonly _raw: RawDuplexStream
  private _done: boolean

  constructor(rawStream: RawDuplexStream) {
    this._raw = rawStream
    this._done = false
  }

  /** Underlying raw stream for Buffer-level access. */
  get raw(): RawDuplexStream {
    return this._raw
  }

  /**
   * Pull the next decoded response. Returns `null` on clean EOF.
   * Decode failure throws `nrpc:codec_decode:` and closes the
   * underlying stream.
   */
  async next(): Promise<Resp | null> {
    if (this._done) return null
    let buf: Buffer | null
    try {
      buf = await this._raw.next()
    } catch (e) {
      this._done = true
      throw e
    }
    if (buf === null || buf === undefined) {
      this._done = true
      return null
    }
    try {
      return jsonDecode(buf) as Resp
    } catch (e) {
      this._done = true
      try {
        await this._raw.close()
      } catch {
        /* swallow — best-effort */
      }
      throw e
    }
  }

  /** Async iterator support over the response stream. */
  async *[Symbol.asyncIterator](): AsyncIterator<Resp> {
    while (true) {
      const value = await this.next()
      if (value === null) return
      yield value
    }
  }

  /** Server-assigned `call_id`. */
  async callId(): Promise<bigint> {
    return await this._raw.callId()
  }

  /** Close the stream. Idempotent. */
  async close(): Promise<void> {
    this._done = true
    try {
      await this._raw.close()
    } catch {
      /* swallow — best-effort */
    }
  }
}

/**
 * Typed outbound response sink for streaming and duplex server
 * handlers. Encode failure throws `nrpc:codec_encode:` and the chunk is
 * NOT sent.
 *
 * Two ways to emit:
 * - `send(value)` never waits. The per-call queue holds 1024 chunks; a
 *   handler that outruns its caller fills it, and `send` then DROPS
 *   the chunk and returns `false` (counted by
 *   `streaming_chunks_dropped_total`).
 * - `await sendWait(value)` waits for room instead, so nothing is
 *   dropped and the handler runs at the caller's pace. Resolves
 *   `false` once the call is gone.
 */
export class TypedResponseSink<Resp = unknown> {
  private readonly _raw: RawResponseSink

  constructor(rawSink: RawResponseSink) {
    this._raw = rawSink
  }

  /** Underlying raw sink for Buffer-level access. */
  get raw(): RawResponseSink {
    return this._raw
  }

  /**
   * Encode + emit one response chunk without waiting. Returns `true`
   * if it was queued, `false` if it was dropped (queue full, or the
   * call is gone). Throws `nrpc:codec_encode:` on encoding failure.
   */
  send(value: Resp): boolean {
    const buf = jsonEncode(value)
    return this._raw.send(buf)
  }

  /**
   * Encode + emit one response chunk, waiting for queue room instead
   * of dropping. Resolves `true` once queued, `false` if the call is
   * gone (stop producing). Throws `nrpc:codec_encode:` on encoding
   * failure.
   */
  sendWait(value: Resp): Promise<boolean> {
    const buf = jsonEncode(value)
    return this._raw.sendWait(buf)
  }
}

// ============================================================================
// RetryPolicy — mirrors net_sdk::mesh_rpc_resilience::RetryPolicy.
//
// Defaults: 3 attempts, 50ms initial backoff, doubling per
// attempt, capped at 1s, full-half jitter on. The retryable
// predicate skips RpcCodecError + RpcNoRouteError + non-transient
// RpcServerError statuses (matches Rust's default_retryable).
// ============================================================================

const DEFAULT_RETRY = Object.freeze({
  maxAttempts: 3,
  initialBackoffMs: 50,
  maxBackoffMs: 1000,
  backoffMultiplier: 2.0,
  jitter: true,
})

// Wire-level RpcStatus codes the default predicate considers
// transient (server-observed). Matches the Rust SDK's default_retryable.
const STATUS_INTERNAL = 0x0006
const STATUS_BACKPRESSURE = 0x0004
const STATUS_TIMEOUT = 0x0003

export function defaultRetryable(err: unknown): boolean {
  // The handler ran and only its reply was lost: a retry would run it again.
  return !handlerRan(err) && isTransient(err)
}

/**
 * The errors that say the provider or the way to it is in trouble, whether or
 * not the call may be repeated.
 */
function isTransient(err: unknown): boolean {
  // Per Rust SDK: NoRoute + Codec are caller-fixable / terminal
  // and never retried. Timeout (caller-side) and Transport
  // always retry. ServerError retries only for canonical
  // transient statuses.
  //
  // Detection strategy: try `err.name` first (a runtime string,
  // dual-module-safe), then fall back to message-prefix matching
  // for raw napi errors that haven't been classified yet.
  // String / null / undefined rejections short-circuit to "not
  // retryable" — the predicate only fires for object-shaped errors.
  if (err === null || err === undefined || typeof err !== 'object') {
    return false
  }
  const errAny = err as { name?: string; status?: number; message?: string }
  const name = errAny.name ?? ''
  switch (name) {
    case 'RpcNoRouteError':
    case 'RpcCodecError':
    case 'RpcCancelledError':
    case 'RpcCapabilityDeniedError':
      // Cancellation is caller-driven — retrying defeats the
      // point. Pinned by `RpcCancelledError`'s class docstring;
      // pre-TS-migration the predicate fell through to the
      // generic `nrpc:` "retry by default" branch and silently
      // re-issued cancelled calls. CapabilityDenied is a signed
      // policy verdict from the target — retry can't change it
      // until the target publishes a more permissive announcement.
      return false
    case 'RpcTimeoutError':
    case 'RpcTransportError':
      return true
    case 'RpcServerError': {
      // Prefer err.status (set by RpcServerError constructor);
      // fall back to parsing the message.
      const status =
        typeof errAny.status === 'number'
          ? errAny.status
          : parseStatusFromMessage(extractMessage(err))
      return (
        status === STATUS_INTERNAL ||
        status === STATUS_BACKPRESSURE ||
        status === STATUS_TIMEOUT
      )
    }
  }
  // Fall back to message prefix. Use the same duck-typed
  // extractor as classifyError so plain-object rejections with a
  // `message` field classify the same way real Errors do.
  const msg = extractMessage(err)
  if (!msg.startsWith('nrpc:')) return false
  if (msg.startsWith('nrpc:no_route:')) return false
  if (msg.startsWith('nrpc:codec_')) return false
  if (msg.startsWith('nrpc:cancelled:')) return false
  if (msg.startsWith('nrpc:capability_denied:')) return false
  if (msg.startsWith('nrpc:server_error:')) {
    const status = parseStatusFromMessage(msg)
    return (
      status === STATUS_INTERNAL ||
      status === STATUS_BACKPRESSURE ||
      status === STATUS_TIMEOUT
    )
  }
  // nrpc:timeout, nrpc:transport, and any future variant → retry.
  return true
}

function parseStatusFromMessage(msg: string | undefined): number | undefined {
  if (!msg) return undefined
  const m = /status=0x([0-9a-fA-F]+)/.exec(msg)
  return m ? parseInt(m[1], 16) : undefined
}

export interface RetryPolicyOptions {
  /** Total attempts (NOT additional retries). Default 3. Must be >= 1. */
  maxAttempts?: number
  /** Backoff before the first retry, in ms. Default 50. */
  initialBackoffMs?: number
  /** Upper bound on per-attempt backoff (true ceiling, after jitter). Default 1000. */
  maxBackoffMs?: number
  /** Multiplicative growth factor between attempts. Default 2.0. */
  backoffMultiplier?: number
  /** Full-half jitter on backoffs. Default true. */
  jitter?: boolean
  /** Predicate: should this error be retried? Default {@link defaultRetryable}. */
  retryable?: (err: unknown) => boolean
}

/**
 * Retry policy. Defaults: 3 attempts, 50ms→1s exponential backoff,
 * full-half jitter on, retryable predicate matches the Rust SDK's
 * `default_retryable` (skips RpcCodecError, RpcNoRouteError,
 * non-transient ServerError statuses, and any error whose handler
 * already ran).
 */
export class RetryPolicy {
  readonly maxAttempts: number
  readonly initialBackoffMs: number
  readonly maxBackoffMs: number
  readonly backoffMultiplier: number
  readonly jitter: boolean
  readonly retryable: (err: unknown) => boolean

  constructor(opts?: RetryPolicyOptions) {
    const merged = { ...DEFAULT_RETRY, ...(opts ?? {}) }
    this.maxAttempts = Math.max(1, merged.maxAttempts | 0)
    this.initialBackoffMs = Math.max(0, merged.initialBackoffMs)
    this.maxBackoffMs = Math.max(this.initialBackoffMs, merged.maxBackoffMs)
    this.backoffMultiplier = Math.max(1.0, merged.backoffMultiplier)
    this.jitter = !!merged.jitter
    const retryable = (opts?.retryable ?? defaultRetryable) as unknown
    if (typeof retryable !== 'function') {
      throw new TypeError(
        'RetryPolicy.retryable must be a function (received ' +
          typeof retryable +
          ')',
      )
    }
    this.retryable = retryable as (err: unknown) => boolean
  }

  /**
   * Compute the backoff for `attempt` (1-indexed). Caps at
   * `maxBackoffMs` AFTER jitter so the cap is a true ceiling.
   */
  computeBackoffMs(attempt: number): number {
    const exp = Math.max(0, attempt - 1)
    const scaled =
      this.initialBackoffMs * Math.pow(this.backoffMultiplier, exp)
    const preCap = Math.min(this.maxBackoffMs, scaled)
    const jittered = this.jitter ? preCap * (0.5 + 0.5 * Math.random()) : preCap
    return Math.min(this.maxBackoffMs, jittered)
  }
}

async function runRetry<T>(
  policy: RetryPolicy,
  op: () => Promise<T>,
): Promise<T> {
  let lastErr: unknown
  for (let attempt = 1; attempt <= policy.maxAttempts; attempt++) {
    try {
      return await op()
    } catch (e) {
      lastErr = e
      if (attempt === policy.maxAttempts || !policy.retryable(e)) {
        throw e
      }
      const ms = policy.computeBackoffMs(attempt)
      if (ms > 0) await sleep(ms)
    }
  }
  // Unreachable under normal control flow (the loop returns or
  // throws), but TS's exhaustiveness requires an explicit throw.
  throw lastErr
}

// ============================================================================
// HedgePolicy — mirrors net_sdk::mesh_rpc_resilience::HedgePolicy.
//
// Fire-then-race: primary at t=0, additional hedges at
// t = delay * idx. First reply (Ok or Err) wins; if every hedge
// fails, surfaces the PRIMARY's error deterministically (matches
// the Rust SDK's M19 fix).
// ============================================================================

const DEFAULT_HEDGE = Object.freeze({
  delayMs: 50,
  hedges: 1,
})

export interface HedgePolicyOptions {
  /** Wait this long after the primary before firing the first hedge. Default 50ms. */
  delayMs?: number
  /** Number of hedge requests in addition to the primary. Default 1. */
  hedges?: number
}

/**
 * Hedge policy. Fire-then-race: primary at t=0, hedges at
 * t = delayMs * idx. First reply wins; if every hedge fails,
 * the primary's error is surfaced deterministically.
 */
export class HedgePolicy {
  readonly delayMs: number
  readonly hedges: number

  constructor(opts?: HedgePolicyOptions) {
    const merged = { ...DEFAULT_HEDGE, ...(opts ?? {}) }
    this.delayMs = Math.max(0, merged.delayMs)
    this.hedges = Math.max(0, merged.hedges | 0)
  }
}

/**
 * `op` starts one call. It may hand `onLost` a function that cancels that
 * call, which runs if another call succeeds while this one is still out. A
 * call with nothing to race gets no `onLost`.
 */
async function runHedge<T>(
  policy: HedgePolicy,
  targets: bigint[],
  op: (target: bigint, onLost?: (cancel: () => void) => void) => Promise<T>,
): Promise<T> {
  if (!Array.isArray(targets) || targets.length === 0) {
    // Plain Error with the stable prefix; user's catch site
    // calls classifyError() to get a typed RpcNoRouteError.
    throw new Error('nrpc:no_route: hedge: empty targets list')
  }
  // Hedges = 0 → degrade to a straight call against targets[0].
  if (policy.hedges === 0 || targets.length === 1) {
    return await op(targets[0])
  }
  // Cap hedges to the available targets (primary + N-1 hedges).
  const fanout = Math.min(targets.length, 1 + policy.hedges)
  const errors: Array<unknown> = new Array(fanout).fill(undefined)
  const cancels = new Map<number, () => void>()
  return await new Promise<T>((resolve, reject) => {
    let settled = false
    let running = fanout
    const launch = async (idx: number): Promise<void> => {
      if (idx > 0) await sleep(policy.delayMs * idx)
      // A launch whose turn comes after the winner never calls.
      if (settled) return
      try {
        const value = await op(targets[idx], (cancel) => {
          cancels.set(idx, cancel)
        })
        if (settled) return
        // The first success answers the caller at once. The calls still
        // out are cancelled, and their outcomes are ignored.
        settled = true
        resolve(value)
        cancels.delete(idx)
        for (const cancel of cancels.values()) {
          try {
            cancel()
          } catch {
            /* best-effort: the answer is already in */
          }
        }
      } catch (e) {
        cancels.delete(idx)
        errors[idx] = e
        running -= 1
        // All failed: the lowest-indexed error, whichever came last, so
        // the outcome is the same across runs.
        if (running === 0) reject(errors[0])
      }
    }
    for (let idx = 0; idx < fanout; idx++) void launch(idx)
  })
}

// ============================================================================
// CircuitBreaker — mirrors net_sdk::mesh_rpc_resilience::CircuitBreaker.
//
// Three-state machine (Closed → Open → HalfOpen → Closed/Open).
// Long-lived; instantiate once per logical downstream and
// share across calls. `breaker.call(() => mesh_rpc_call(...))`
// composes around any async op.
// ============================================================================

export type BreakerState = 'closed' | 'open' | 'half-open'

const STATE_CLOSED: BreakerState = 'closed'
const STATE_OPEN: BreakerState = 'open'
const STATE_HALF_OPEN: BreakerState = 'half-open'

const DEFAULT_BREAKER = Object.freeze({
  failureThreshold: 5,
  resetAfterMs: 30_000,
  successThreshold: 1,
})

export function defaultBreakerFailure(err: unknown): boolean {
  // Mirror default_breaker_failure — the "transient infra
  // failures" count toward tripping, also when the handler had
  // already run; codec / no-route / app errors don't.
  return isTransient(err)
}

// BreakerOpenError extends `Error` (not RpcError) so its identity
// is local to this module — the test imports BreakerOpenError
// from this same file, so `instanceof` works. Users who catch
// "any RPC failure" with `instanceof RpcError` should also catch
// `instanceof BreakerOpenError` separately when using the
// breaker. The `nrpc:breaker_open:` message prefix lets
// `classifyError` route this through the generic `RpcError` base
// for users who want a unified catch.
export class BreakerOpenError extends Error {
  constructor() {
    super('nrpc:breaker_open: circuit breaker is open')
    this.name = 'BreakerOpenError'
    Object.setPrototypeOf(this, BreakerOpenError.prototype)
  }
}

export interface CircuitBreakerOptions {
  /** Consecutive failures before tripping. Default 5. */
  failureThreshold?: number
  /** Cooldown before transitioning Open → HalfOpen. Default 30000. */
  resetAfterMs?: number
  /** Successful probes needed to close from HalfOpen. Default 1. */
  successThreshold?: number
  /** Predicate: does this error count as a failure? Default {@link defaultBreakerFailure}. */
  failurePredicate?: (err: unknown) => boolean
}

type Admission = 'closed' | 'half-open-probe' | 'reject'

/**
 * Three-state circuit breaker. Long-lived; instantiate once per
 * logical downstream and share. `breaker.call(() => ...)`
 * composes around any async op.
 */
export class CircuitBreaker {
  readonly failureThreshold: number
  readonly resetAfterMs: number
  readonly successThreshold: number
  readonly failurePredicate: (err: unknown) => boolean

  private _state: BreakerState
  private _consecutiveFailures: number
  private _consecutiveSuccesses: number
  private _openedAt: number
  private _probeInFlight: boolean

  constructor(opts?: CircuitBreakerOptions) {
    const merged = { ...DEFAULT_BREAKER, ...(opts ?? {}) }
    this.failureThreshold = Math.max(1, merged.failureThreshold | 0)
    this.resetAfterMs = Math.max(0, merged.resetAfterMs)
    this.successThreshold = Math.max(1, merged.successThreshold | 0)
    const predicate = (opts?.failurePredicate ??
      defaultBreakerFailure) as unknown
    if (typeof predicate !== 'function') {
      throw new TypeError(
        'CircuitBreaker.failurePredicate must be a function (received ' +
          typeof predicate +
          ')',
      )
    }
    this.failurePredicate = predicate as (err: unknown) => boolean
    this._state = STATE_CLOSED
    this._consecutiveFailures = 0
    this._consecutiveSuccesses = 0
    this._openedAt = 0
    this._probeInFlight = false
  }

  state(): BreakerState {
    // Lazy "Open → HalfOpen on cooldown elapsed" transition: we
    // probe at admission time, not on a background timer.
    return this._state
  }

  consecutiveFailures(): number {
    return this._consecutiveFailures
  }

  reset(): void {
    this._state = STATE_CLOSED
    this._consecutiveFailures = 0
    this._consecutiveSuccesses = 0
    this._openedAt = 0
    this._probeInFlight = false
  }

  /**
   * Wrap an async op. Returns its value on success, throws on
   * failure (or on rejection). When the breaker is `Open` within
   * its cooldown, throws `BreakerOpenError` without invoking
   * `op`.
   *
   * Both success and failure paths record the outcome through
   * `_recordOutcome`, which is responsible for clearing
   * `_probeInFlight` on the half-open-probe admission. A
   * synchronous throw inside `op` (rare — `await` is always at
   * `op`'s call site) is still routed through the catch arm.
   */
  async call<T>(op: () => Promise<T>): Promise<T> {
    const admission = this._tryAdmit()
    if (admission === 'reject') {
      throw new BreakerOpenError()
    }
    try {
      const value = await op()
      this._recordOutcome(admission, true, undefined)
      return value
    } catch (e) {
      this._recordOutcome(admission, false, e)
      throw e
    }
  }

  private _tryAdmit(): Admission {
    if (this._state === STATE_CLOSED) return 'closed'
    if (this._state === STATE_OPEN) {
      const elapsed = Date.now() - this._openedAt
      if (elapsed >= this.resetAfterMs) {
        this._state = STATE_HALF_OPEN
        this._consecutiveSuccesses = 0
        this._probeInFlight = true
        return 'half-open-probe'
      }
      return 'reject'
    }
    // HalfOpen — at most one probe at a time.
    if (this._probeInFlight) return 'reject'
    this._probeInFlight = true
    return 'half-open-probe'
  }

  private _recordOutcome(
    admission: Admission,
    ok: boolean,
    err: unknown,
  ): void {
    if (admission === 'closed') {
      if (ok) {
        this._consecutiveFailures = 0
      } else if (this.failurePredicate(err)) {
        this._consecutiveFailures += 1
        if (this._consecutiveFailures >= this.failureThreshold) {
          this._state = STATE_OPEN
          this._openedAt = Date.now()
          this._consecutiveSuccesses = 0
        }
      }
      return
    }
    // half-open-probe
    this._probeInFlight = false
    if (ok) {
      this._consecutiveSuccesses += 1
      if (this._consecutiveSuccesses >= this.successThreshold) {
        this._state = STATE_CLOSED
        this._consecutiveFailures = 0
        this._consecutiveSuccesses = 0
        this._openedAt = 0
      }
    } else if (this.failurePredicate(err)) {
      // Failed probe → re-open with fresh cooldown.
      this._state = STATE_OPEN
      this._openedAt = Date.now()
      this._consecutiveFailures = 0
      this._consecutiveSuccesses = 0
    }
    // Predicate said "not a failure" (e.g. application error) →
    // leave state HalfOpen for the next probe.
  }
}

// ============================================================================
// Helpers.
// ============================================================================

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

interface WiredAbortSignal {
  rawOpts: CallOptions | undefined
  detach: () => void
}

/**
 * Wire an AbortSignal (`opts.signal`) into the raw napi cancel
 * surface. Returns `{ rawOpts, detach }`:
 *
 *   - `rawOpts` is the option object to pass to the raw call,
 *     with `cancelToken` populated when a signal was provided
 *     (the raw napi side does not understand `signal`).
 *   - `detach` MUST be called from a `finally` block on the call
 *     site to remove the abort listener regardless of
 *     success/failure path. Idempotent.
 *
 * If no signal is provided (or the signal is already aborted),
 * the wrapper either short-circuits or returns the rawOpts
 * unchanged so the non-cancellable fast path stays free of
 * tokio-spawn / registry overhead.
 */
function wireAbortSignal(
  raw: RawMeshRpc,
  opts: CallOptions | undefined,
): WiredAbortSignal {
  if (!opts || !opts.signal) {
    return { rawOpts: opts, detach: () => {} }
  }
  const signal = opts.signal
  // If the signal is already aborted, fail fast — don't even
  // start the call.
  if (signal.aborted) {
    throw new Error('nrpc:cancelled: AbortSignal already aborted')
  }
  // Mint a token, copy opts (drop `signal` since the napi side
  // doesn't know it), attach a listener that calls cancelCall on
  // abort. The listener removes itself on detach so the AbortSignal
  // can be reused for a subsequent call without leaking handlers.
  const token = raw.reserveCancelToken()
  const rawOpts: CallOptions = { ...opts, cancelToken: token }
  delete rawOpts.signal
  let detached = false
  const onAbort = (): void => {
    if (detached) return
    try {
      raw.cancelCall(token)
    } catch {
      /* swallow — best-effort */
    }
  }
  signal.addEventListener('abort', onAbort, { once: true })
  return {
    rawOpts,
    detach: () => {
      if (detached) return
      detached = true
      signal.removeEventListener('abort', onAbort)
    },
  }
}

/**
 * Build an Error a typed serve handler can throw to surface a
 * specific application status code to the caller. The Rust
 * binding parses messages of the form
 * `nrpc:app_error:0x<code>:<body>` and maps them to
 * `RpcStatus::Application(code)` — without this prefix the
 * thrown error becomes a generic `RpcStatus::Internal`. Mirrors
 * the Python binding's `RpcAppError(code, body)`.
 *
 * Use cases: typed handlers that want to return 4xx-style
 * application errors (`NRPC_TYPED_BAD_REQUEST`,
 * `NRPC_TYPED_HANDLER_ERROR`, custom app codes >= 0x8000).
 *
 * @example
 *   rpc.serve('echo', (req) => {
 *     if (typeof req.text !== 'string') {
 *       throw appError(NRPC_TYPED_BAD_REQUEST,
 *                      JSON.stringify({error: 'missing text'}))
 *     }
 *     return { echo: req.text }
 *   })
 */
export function appError(code: number, body: string | Buffer): Error {
  if (typeof code !== 'number' || code < 0 || code > 0xffff) {
    throw new TypeError(
      `appError: code must be a 0..=0xFFFF integer (got ${code})`,
    )
  }
  let bodyStr: string
  if (typeof body === 'string') {
    bodyStr = body
  } else if (Buffer.isBuffer(body)) {
    bodyStr = body.toString('utf8')
  } else {
    bodyStr = String(body ?? '')
  }
  // The Rust parser splits on the FIRST colon after `0x<hex>:`,
  // so the body itself can contain colons safely.
  const codeHex = code.toString(16).padStart(4, '0')
  return new Error(`nrpc:app_error:0x${codeHex}:${bodyStr}`)
}

// Status code constants (parallel to NRPC_TYPED_BAD_REQUEST /
// NRPC_TYPED_HANDLER_ERROR in the Rust SDK).
/** RpcStatus::Application(0x8000): typed handler bad-request body. */
export const NRPC_TYPED_BAD_REQUEST = 0x8000 as const
/** RpcStatus::Application(0x8001): typed handler returned `throw`. */
export const NRPC_TYPED_HANDLER_ERROR = 0x8001 as const

/**
 * Convert the napi POD shape (`RawRpcCallEvent` with flat
 * `statusKind` / `statusMessage` fields) into the TS-idiomatic
 * tagged `RpcCallEvent`. Exported for tests that need to
 * synthesize observer events; production code receives already-
 * decoded events via `TypedMeshRpc.setObserver`.
 */
export function rawEventToTyped(raw: RawRpcCallEvent): RpcCallEvent {
  let status: RpcCallStatus
  switch (raw.statusKind) {
    case STATUS_KIND_OK:
      status = { kind: 'ok' }
      break
    case STATUS_KIND_ERROR:
      status = { kind: 'error', message: raw.statusMessage ?? '' }
      break
    case STATUS_KIND_TIMEOUT:
      status = { kind: 'timeout' }
      break
    case STATUS_KIND_CANCELED:
      status = { kind: 'canceled' }
      break
  }
  return {
    caller: raw.caller,
    callee: raw.callee,
    method: raw.method,
    latencyMs: raw.latencyMs,
    status,
    requestBytes: raw.requestBytes,
    responseBytes: raw.responseBytes,
    direction: raw.direction,
    tsUnixMs: raw.tsUnixMs,
  }
}

/**
 * Default sink for a failing `TypedMeshRpc.setObserver` handler: a
 * process warning, never an exception escaping into the native
 * observer dispatch (NCALL-03). Mirrors the SDK's stream-handler sink.
 *
 * @internal
 */
export function reportObserverError(error: unknown): void {
  let message: string
  try {
    message =
      error instanceof Error ? (error.stack ?? error.message) : String(error)
  } catch {
    // `String(error)` runs user code (`toString`, `Symbol.toPrimitive`)
    // and can itself throw — or be a symbol-less object with none.
    message = '<unprintable observer error>'
  }
  try {
    process.emitWarning(`rpc observer threw: ${message}`, 'NetRpcObserverError')
  } catch {
    // A sink that cannot report must still not throw.
  }
}

/** Swallow a rejection of `value` if it is a thenable; ignore anything else. */
function consumeRejection(value: unknown): void {
  if (value === null || (typeof value !== 'object' && typeof value !== 'function')) return
  try {
    const then = (value as { then?: unknown }).then
    if (typeof then === 'function') {
      then.call(value, undefined, () => {
        // Deliberately ignored: the error sink itself failed.
      })
    }
  } catch {
    // A throwing `then` getter on the sink's result is ignored too.
  }
}

/**
 * Run an observer so that neither a synchronous throw nor a rejected
 * Promise escapes: both go to {@link reportObserverError}. Same shape
 * as the SDK's `callIsolated` (`sdk-ts/src/_internal.ts`) — this
 * package cannot import the SDK, which depends on it.
 *
 * @internal
 */
export function callObserverIsolated(
  run: () => unknown,
  onError: (error: unknown) => unknown = reportObserverError,
): void {
  const report = (error: unknown): void => {
    let sunk: unknown
    try {
      sunk = onError(error)
    } catch {
      // An onError that itself throws must not escape either.
      return
    }
    // An `async` onError that rejects must not escape as an unhandled
    // rejection either, as in the SDK's `callIsolated`.
    consumeRejection(sunk)
  }
  let result: unknown
  try {
    result = run()
  } catch (error) {
    report(error)
    return
  }
  if (
    result !== null &&
    (typeof result === 'object' || typeof result === 'function')
  ) {
    try {
      // The `then` read is inside the try: a thenable whose `then`
      // getter throws must be reported, not escape.
      const then = (result as { then?: unknown }).then
      if (typeof then === 'function') {
        then.call(result, undefined, report)
      }
    } catch (error) {
      report(error)
    }
  }
}
