// Typed error classes for CortEX / NetDB / nRPC operations.
//
// The napi binding throws plain `Error` objects with stable prefixes
// (`cortex:` / `netdb:` / `nrpc:`) that `classifyError()` inspects to
// re-throw a typed error. Catch with `instanceof`:
//
//   import { NetDb } from '@net-mesh/core';
//   import { CortexError, classifyError } from '@net-mesh/core/errors';
//
//   try {
//     db.tasks.create(1n, 'x', 100n);
//   } catch (e) {
//     throw classifyError(e); // CortexError / NetDbError / original
//   }
//
// Prefixes mirror `ERR_*_PREFIX` in `bindings/node/src/cortex.rs`
// and `bindings/node/src/mesh_rpc.rs`. Keep the strings in lockstep.

const ERR_CORTEX_PREFIX = 'cortex:'
const ERR_NETDB_PREFIX = 'netdb:'
const ERR_NRPC_PREFIX = 'nrpc:'
const ERR_GATEWAY_PREFIX = 'gateway:'
// Paid A2A (NODE_A2A_PAID_ADMISSION_PLAN.md D4). Mirror the `ERR_*`
// constants in `bindings/node/src/a2a.rs` / `src/a2a_paid.rs`.
const ERR_A2A_PAYMENT_REFUSED_PREFIX = 'a2a:payment_refused:'
const ERR_A2A_JOURNAL_OWNED_ELSEWHERE_PREFIX = 'a2a:journal_owned_elsewhere:'
const ERR_A2A_INVALID_ARGUMENT_PREFIX = 'a2a:invalid_argument:'

export class CortexError extends Error {
  constructor(detail?: string) {
    super(detail ?? 'cortex adapter error')
    this.name = 'CortexError'
    Object.setPrototypeOf(this, CortexError.prototype)
  }
}

export class NetDbError extends Error {
  constructor(detail?: string) {
    super(detail ?? 'netdb error')
    this.name = 'NetDbError'
    Object.setPrototypeOf(this, NetDbError.prototype)
  }
}

// The CapabilityGateway throws (rejects) ONLY for transport/programming
// failures behind a `gateway:` prefix — e.g. the mesh node was shut down at
// construction. Gate *outcomes* (denied / requires_payment_approval / …) are
// never thrown: they are the status-JSON string the method resolves to.
export class GatewayError extends Error {
  constructor(detail?: string) {
    super(detail ?? 'capability gateway error')
    this.name = 'GatewayError'
    Object.setPrototypeOf(this, GatewayError.prototype)
  }
}

// Paid A2A. A provider's payment or admission refusal on the raw paid submit
// (`NetMesh.submitTaskPaid`). The native message is the prefix, the
// provider's `net.payment.failure@1` schematic as compact JSON (or `null`), a
// newline, and the human message. `schematic` keeps that JSON byte-for-byte —
// it is never re-encoded here, because its `extra` map is open and a JS
// parse/stringify round trip could round a number in it.
export class PaymentRefusedError extends Error {
  /** The provider's `net.payment.failure@1` schematic as JSON, if it sent one. */
  readonly schematic: string | undefined
  constructor(detail?: string, schematic?: string) {
    super(detail ?? 'payment refused')
    this.name = 'PaymentRefusedError'
    this.schematic = schematic
    Object.setPrototypeOf(this, PaymentRefusedError.prototype)
  }
}

// Another holder owns the A2A admission journal: another PaymentProvider in
// this process or another, or tasks launched under a stopped handle that are
// still running. Let them finish (or cancel them); never delete the
// `.owner` sidecar.
export class JournalOwnedElsewhereError extends Error {
  constructor(detail?: string) {
    super(detail ?? 'a2a admission journal owned elsewhere')
    this.name = 'JournalOwnedElsewhereError'
    Object.setPrototypeOf(this, JournalOwnedElsewhereError.prototype)
  }
}

// The caller's own input was refused (a malformed document, a selector naming
// nothing, a catalog value out of range, a brief the wire cannot carry). Not a
// transport failure: retrying unchanged cannot succeed.
export class A2aInvalidArgumentError extends Error {
  constructor(detail?: string) {
    super(detail ?? 'a2a invalid argument')
    this.name = 'A2aInvalidArgumentError'
    Object.setPrototypeOf(this, A2aInvalidArgumentError.prototype)
  }
}

function classifyPaymentRefused(msg: string): PaymentRefusedError {
  const tail = msg.slice(ERR_A2A_PAYMENT_REFUSED_PREFIX.length).replace(/^ /, '')
  const nl = tail.indexOf('\n')
  if (nl === -1) {
    // Not the documented shape; the whole message is the detail rather than
    // an invented one.
    return new PaymentRefusedError(msg)
  }
  const schematic = tail.slice(0, nl)
  return new PaymentRefusedError(tail.slice(nl + 1), schematic === 'null' ? undefined : schematic)
}

// nRPC error hierarchy. Mirrors net::adapter::net::mesh_rpc::RpcError;
// the napi binding's mesh_rpc.rs::nrpc_err_from_inner emits each
// variant under a stable kind segment after the `nrpc:` prefix:
//
//   nrpc:no_route           -> RpcNoRouteError
//   nrpc:timeout            -> RpcTimeoutError
//   nrpc:server_error       -> RpcServerError
//   nrpc:transport          -> RpcTransportError
//   nrpc:codec_encode       -> RpcCodecError(direction='encode')
//   nrpc:codec_decode       -> RpcCodecError(direction='decode')
//   nrpc:cancelled          -> RpcCancelledError
//   nrpc:capability_denied  -> RpcCapabilityDeniedError
//   nrpc:* (anything else)  -> RpcError (the base class)
//
// Catch with `instanceof RpcError` for "any nRPC failure", or
// drill down to a concrete subclass for specific handling. The
// default retry / circuit-breaker policies in @net-mesh/core/mesh_rpc
// skip RpcCodecError (caller-fixable local bug) by default — same
// behavior as the Rust SDK's default_retryable predicate.

export class RpcError extends Error {
  constructor(detail?: string) {
    super(detail ?? 'rpc error')
    this.name = 'RpcError'
    Object.setPrototypeOf(this, RpcError.prototype)
  }
}

export class RpcNoRouteError extends RpcError {
  constructor(detail?: string) {
    super(detail ?? 'no route to target')
    this.name = 'RpcNoRouteError'
    Object.setPrototypeOf(this, RpcNoRouteError.prototype)
  }
}

export class RpcTimeoutError extends RpcError {
  // `declare` so tsc emits no field-init for the property: matches
  // the JS version's "set only when matched" semantics, so
  // `'elapsedMs' in err` stays false on a no-match instance instead
  // of becoming true with `undefined` (the useDefineForClassFields
  // default at target ES2022+).
  /** Caller-side elapsed time, parsed out of `elapsed_ms=N` in the message. */
  declare readonly elapsedMs?: number
  constructor(detail?: string) {
    super(detail ?? 'rpc timeout')
    this.name = 'RpcTimeoutError'
    Object.setPrototypeOf(this, RpcTimeoutError.prototype)
    // Best-effort parse of `elapsed_ms=N` so callers can read
    // `err.elapsedMs` without re-parsing the message.
    const m = /elapsed_ms=(\d+)/.exec(detail ?? '')
    if (m) (this as { elapsedMs?: number }).elapsedMs = Number(m[1])
  }
}

export class RpcServerError extends RpcError {
  // See `declare` rationale on `RpcTimeoutError.elapsedMs`.
  /** Wire-level RpcStatus parsed out of `status=0xNNNN` in the message. */
  declare readonly status?: number
  /**
   * `true` when the handler already ran and only its reply was lost, so that
   * calling again runs it again. Absent otherwise. NOT retried by the default
   * retry policy.
   */
  declare readonly handlerRan?: boolean
  constructor(detail?: string, handlerRan?: boolean) {
    super(detail ?? 'rpc server error')
    this.name = 'RpcServerError'
    Object.setPrototypeOf(this, RpcServerError.prototype)
    // Parse `status=0xNNNN` so callers can pattern-match by
    // status code (e.g. err.status === 0x8001 → typed-handler
    // application error).
    const m = /status=0x([0-9a-fA-F]+)/.exec(detail ?? '')
    if (m) (this as { status?: number }).status = parseInt(m[1], 16)
    if (handlerRan) (this as { handlerRan?: boolean }).handlerRan = true
  }
}

export class RpcTransportError extends RpcError {
  constructor(detail?: string) {
    super(detail ?? 'rpc transport error')
    this.name = 'RpcTransportError'
    Object.setPrototypeOf(this, RpcTransportError.prototype)
  }
}

export class RpcCodecError extends RpcError {
  /** Which side of the call surfaced the codec failure. */
  readonly direction?: 'encode' | 'decode'
  constructor(detail?: string, direction?: 'encode' | 'decode') {
    super(detail ?? 'rpc codec error')
    this.name = 'RpcCodecError'
    // `direction` is always passed through, so it's a regular
    // assignment (no `declare`-dance needed — `'direction' in err`
    // is `true` regardless of whether a specific value was provided).
    this.direction = direction
    Object.setPrototypeOf(this, RpcCodecError.prototype)
  }
}

/**
 * Caller-driven cancellation. Raised when an in-flight unary
 * call is aborted via `MeshRpc.cancelCall(token)` or via an
 * AbortSignal attached through the typed wrapper's `opts.signal`.
 * CANCEL has been published to the server; the server-side
 * handler observes its `ctx.cancellation` token. Caller-fixable
 * / terminal — NOT retried by the default retry policy.
 */
export class RpcCancelledError extends RpcError {
  constructor(detail?: string) {
    super(detail ?? 'rpc cancelled')
    this.name = 'RpcCancelledError'
    Object.setPrototypeOf(this, RpcCancelledError.prototype)
  }
}

/**
 * v0.4 capability-auth gate denied the call. The target's signed
 * `CapabilityAnnouncement` either does not list the requested
 * `nrpc:<service>` tag, or it lists the tag with allow-lists the
 * caller does not match. Terminal — NOT retried by the default
 * retry policy. Only a fresh (more permissive) announcement from
 * the target can change the verdict.
 */
export class RpcCapabilityDeniedError extends RpcError {
  constructor(detail?: string) {
    super(detail ?? 'rpc capability denied')
    this.name = 'RpcCapabilityDeniedError'
    Object.setPrototypeOf(this, RpcCapabilityDeniedError.prototype)
  }
}

/**
 * Inspect an error's message prefix and return a typed error if it
 * matches the napi binding's contract. Non-matching errors are
 * returned unchanged — caller can `throw` the result unconditionally.
 *
 * Duck-typed on `e.message`: napi rejections are real Error
 * instances, but top-level catch handlers may also see arbitrary
 * non-Error values (a thrown string, a plain `{message}` object).
 * We mirror the JS contract — accept anything with a string
 * `message` field — so cross-runtime catch sites don't lose
 * classification just because the throw happened in a context
 * where `instanceof Error` is unreliable (vm boundaries, polyfills).
 */
// ---------------------------------------------------------------------------
// Organization capability auth — four domains plus the parser fallback.
//
// Lives here rather than in `org.ts` so this module stays free of any native
// import: `abi_stability.test.ts` and the org vocabulary test build synthetic
// `Error` objects and run WITHOUT a compiled cdylib, which is what lets a
// vocabulary rename fail before the native module is rebuilt.
// ---------------------------------------------------------------------------

const ERR_ORG_PREFIX = 'org:'

/**
 * Base for every organization error.
 *
 * The `domain` is the load-bearing fact: it says WHERE the refusal happened.
 * Use {@link OrgError.isLocal} rather than inspecting the message.
 */
export class OrgError extends Error {
  /** Wire domain token: `credentials` | `discovery` | `admission_denied` | `rpc` | `unknown`. */
  readonly domain: string
  /** Wire kind token within the domain, when one could be parsed. */
  readonly kind?: string

  constructor(message: string, domain: string, kind?: string) {
    super(message)
    this.name = 'OrgError'
    this.domain = domain
    this.kind = kind
  }

  /**
   * Whether the request never left this process.
   *
   * `true` for credential and discovery failures — nothing was sent, so retry
   * and audit semantics are entirely local. `false` for everything else,
   * INCLUDING `unknown`, which claims nothing either way.
   */
  get isLocal(): boolean {
    return this.domain === 'credentials' || this.domain === 'discovery'
  }
}

/** Local: the credential set could not authorize this call. Nothing was sent. */
export class OrgCredentialsError extends OrgError {
  constructor(message: string, kind?: string) {
    super(message, 'credentials', kind)
    this.name = 'OrgCredentialsError'
  }
}

/** Local: no provider this credential set may call was found. Nothing was sent. */
export class OrgDiscoveryError extends OrgError {
  constructor(message: string, kind?: string) {
    super(message, 'discovery', kind)
    this.name = 'OrgDiscoveryError'
  }
}

/**
 * Remote: the provider's admission engine refused the call.
 *
 * `reason` is one of three coarse buckets by design — a precise remote reason
 * would be a credential oracle. Do not infer more from timing or retries.
 */
export class OrgAdmissionDeniedError extends OrgError {
  /** `denied` | `not_supported` | `unavailable`. */
  readonly reason: string
  constructor(message: string, reason: string) {
    super(message, 'admission_denied', reason)
    this.name = 'OrgAdmissionDeniedError'
    this.reason = reason
  }
}

/**
 * The vocabulary could not be parsed.
 *
 * This binding and the native module disagree about the `org:` contract — an
 * internal compatibility failure, not an admission result. It deliberately does
 * NOT impersonate one of the four domains: reporting `admission_denied` for a
 * string we could not parse would assert that a request reached a provider and
 * its admission engine evaluated it.
 */
export class OrgUnclassifiedError extends OrgError {
  constructor(message: string) {
    super(message, 'unknown')
    this.name = 'OrgUnclassifiedError'
  }
}

/**
 * Reclassify a thrown error into the org taxonomy.
 *
 * Mirrors Rust's `parse_org_wire`, and is pinned against it by
 * `tests/cross_lang_org/error_vectors.json`. Anything that is not an `org:`
 * string with a domain this build knows becomes {@link OrgUnclassifiedError}.
 */
export function classifyOrgError(e: unknown): unknown {
  const msg = e instanceof Error ? e.message : typeof e === 'string' ? e : ''
  if (!msg.startsWith(ERR_ORG_PREFIX)) return e

  const rest = msg.slice(ERR_ORG_PREFIX.length)
  const firstColon = rest.indexOf(':')
  if (firstColon <= 0) return new OrgUnclassifiedError(msg)

  const domain = rest.slice(0, firstColon)
  const afterDomain = rest.slice(firstColon + 1)
  const secondColon = afterDomain.indexOf(':')
  const kind = secondColon === -1 ? afterDomain : afterDomain.slice(0, secondColon)
  if (kind.length === 0) return new OrgUnclassifiedError(msg)

  switch (domain) {
    case 'credentials':
      return new OrgCredentialsError(msg, kind)
    case 'discovery':
      return new OrgDiscoveryError(msg, kind)
    case 'admission_denied':
      return new OrgAdmissionDeniedError(msg, kind)
    case 'rpc':
      // `org:rpc:` reuses the frozen nRPC kind vocabulary rather than minting
      // second names, so the kind is already meaningful to nRPC consumers.
      return new OrgError(msg, 'rpc', kind)
    default:
      // Includes a literal `unknown` domain: that is a fallback classification,
      // never something a peer asserts.
      return new OrgUnclassifiedError(msg)
  }
}


// ---------------------------------------------------------------------------
// Subnet authority provisioning — one LOCAL envelope, no domains.
//
// Same native-free rationale as the org section above: the stable-kind
// fixture test runs without a compiled cdylib.
// ---------------------------------------------------------------------------

const ERR_SUBNET_PREFIX = 'subnet:'

/**
 * A subnet provisioning/configuration failure — the stable
 * `subnet:<kind>` envelope (`SUBNET_AUTH_SDK_PLAN.md` R4).
 *
 * Always LOCAL and startup-shaped: configuration, decode, or install
 * refused before (or without) any node-state mutation. These are never
 * call-path domains — a remote exported-call refusal surfaces through
 * the org taxonomy above, and this class never impersonates one.
 *
 * `kind` is either a core reason code (e.g. `invalid_format`,
 * `scope_not_ancestor`) or a local configuration kind (e.g.
 * `unknown_export_name`), pinned for every language by
 * `tests/cross_lang_subnet/stable_kinds.json`.
 */
export class SubnetProvisionError extends Error {
  /** The stable kind token after the `subnet:` prefix. */
  readonly kind: string

  constructor(message: string, kind: string) {
    super(message)
    this.name = 'SubnetProvisionError'
    this.kind = kind
  }
}

/**
 * Recover the stable kind token from a `subnet:` wire string, or
 * `undefined` when the message carries no envelope at all.
 *
 * The envelope is SCANNED for, not required at position 0. Construction
 * and admin failures lead with it (`subnet:invalid_format`), but serve
 * registration WRAPS it in provider-setup prose (`subnet-exported serve
 * registration failed: … subnet:unknown_export_name: …`) — and a
 * bare-prefix parse silently declined to classify exactly the failure
 * applications hit most. Matches Go's `ParseSubnetKind` and Python's
 * `net.subnet.parse_subnet_kind`: the token runs to the next colon or
 * whitespace.
 */
export function parseSubnetKind(e: unknown): string | undefined {
  const msg = extractMessage(e)
  const marker = msg.indexOf(ERR_SUBNET_PREFIX)
  if (marker < 0) return undefined
  const rest = msg.slice(marker + ERR_SUBNET_PREFIX.length)
  const end = rest.search(/[:\s]/)
  const kind = (end === -1 ? rest : rest.slice(0, end)).trim()
  return kind.length === 0 ? undefined : kind
}

/**
 * Reclassify a thrown error into {@link SubnetProvisionError}.
 *
 * The kind is taken verbatim from the wire — an unrecognized kind still
 * classifies (the class asserts "local provisioning failure", which the
 * envelope alone establishes; the kind is data, and inventing a
 * substitute for one we don't know would be the counterfeit the org
 * taxonomy's `unknown` rule exists to prevent).
 */
export function classifySubnetError(e: unknown): unknown {
  const kind = parseSubnetKind(e)
  if (kind === undefined) return e
  return new SubnetProvisionError(extractMessage(e), kind)
}

export function classifyError(e: unknown): unknown {
  const msg = extractMessage(e)
  if (msg.startsWith(ERR_CORTEX_PREFIX)) {
    return new CortexError(msg)
  }
  if (msg.startsWith(ERR_NETDB_PREFIX)) {
    return new NetDbError(msg)
  }
  if (msg.startsWith(ERR_NRPC_PREFIX)) {
    return classifyRpcError(msg, handlerRan(e))
  }
  if (msg.startsWith(ERR_GATEWAY_PREFIX)) {
    return new GatewayError(msg)
  }
  if (msg.startsWith(ERR_ORG_PREFIX)) {
    return classifyOrgError(e)
  }
  if (msg.startsWith(ERR_A2A_PAYMENT_REFUSED_PREFIX)) {
    return classifyPaymentRefused(msg)
  }
  if (msg.startsWith(ERR_A2A_JOURNAL_OWNED_ELSEWHERE_PREFIX)) {
    return new JournalOwnedElsewhereError(msg)
  }
  if (msg.startsWith(ERR_A2A_INVALID_ARGUMENT_PREFIX)) {
    return new A2aInvalidArgumentError(msg)
  }
  // Scanned, not prefix-matched — the serve-registration wrap carries the
  // envelope mid-message. Runs LAST so a leading `org:` / `nrpc:` / … wins
  // its own taxonomy even if the detail clause mentions a subnet.
  const subnetKind = parseSubnetKind(e)
  if (subnetKind !== undefined) {
    return new SubnetProvisionError(msg, subnetKind)
  }
  return e
}

/**
 * Pull a `message` field off any value, with the same permissive
 * semantics as `(e && e.message) || ''` from the JS source. Used
 * by `classifyError` and by `defaultRetryable` in
 * `@net-mesh/core/mesh_rpc` to keep the catch-site contract uniform.
 */
export function extractMessage(e: unknown): string {
  if (e === null || e === undefined) return ''
  if (typeof e === 'string') return e
  if (typeof e !== 'object') return ''
  const msg = (e as { message?: unknown }).message
  return typeof msg === 'string' ? msg : ''
}

/**
 * Whether a failed call's handler already ran and only its reply was lost, so
 * that calling again runs it again. Accepts the error a call threw as it is,
 * or what `classifyError` made of it.
 */
export function handlerRan(e: unknown): boolean {
  if (e === null || typeof e !== 'object') return false
  const err = e as { handlerRan?: unknown; cause?: unknown }
  // The native binding marks the raw error with this `cause`.
  return (
    err.handlerRan === true || extractMessage(err.cause) === 'nrpc-handler-ran'
  )
}

function classifyRpcError(msg: string, ran: boolean): RpcError {
  // Strip the `nrpc:` prefix; the next segment up to the first
  // `:` is the kind. Examples:
  //   nrpc:no_route: target=0x... reason=...
  //   nrpc:codec_encode: client encode: ...
  const after = msg.slice(ERR_NRPC_PREFIX.length)
  const colonIdx = after.indexOf(':')
  const kind = colonIdx === -1 ? after : after.slice(0, colonIdx)
  switch (kind) {
    case 'no_route':
      return new RpcNoRouteError(msg)
    case 'timeout':
      return new RpcTimeoutError(msg)
    case 'server_error':
      return new RpcServerError(msg, ran)
    case 'transport':
      return new RpcTransportError(msg)
    case 'codec_encode':
      return new RpcCodecError(msg, 'encode')
    case 'codec_decode':
      return new RpcCodecError(msg, 'decode')
    case 'cancelled':
      return new RpcCancelledError(msg)
    case 'capability_denied':
      return new RpcCapabilityDeniedError(msg)
    default:
      return new RpcError(msg)
  }
}
