/**
 * Module-internal handles used by sibling SDK modules to share
 * the underlying NAPI objects without exposing them on the
 * public class surface.
 *
 * Previously this was a leading-underscore method (`_napiRuntime`,
 * `_napiNetMesh`) on each wrapper class. That left a runtime-
 * discoverable escape hatch: a consumer casting the class instance
 * to `any` could call the method and reach the unstable NAPI
 * surface, bypassing the wrapper's typed error / lifecycle
 * boundaries. `stripInternal: true` hid the method from emitted
 * `.d.ts` but the method still existed on every instance.
 *
 * This file swaps that for a WeakMap-per-handle so the napi
 * pointer is keyed off the wrapper instance but is NOT a property
 * of it. Only code that imports these helpers directly can reach
 * the native pointer; the helpers are `@internal` and never
 * re-exported from `index.ts`, so a consumer would have to deep-
 * import this file deliberately — the usual "you're breaking the
 * seal" ergonomics.
 *
 * @internal
 * @packageDocumentation
 */

import type {
  DaemonRuntime as NapiDaemonRuntime,
  NetMesh as NapiNetMesh,
} from '@net-mesh/core';

// `WeakMap<object, …>` avoids pinning the wrapper in memory — when
// a DaemonRuntime is garbage-collected the entry evicts automatically.
const napiRuntimes = new WeakMap<object, NapiDaemonRuntime>();
const napiMeshes = new WeakMap<object, NapiNetMesh>();

/** @internal */
export function setNapiRuntime(
  host: object,
  napi: NapiDaemonRuntime,
): void {
  napiRuntimes.set(host, napi);
}

/** @internal */
export function getNapiRuntime(host: object): NapiDaemonRuntime {
  const r = napiRuntimes.get(host);
  if (!r) {
    throw new Error(
      'internal: no NAPI runtime registered for this DaemonRuntime — ' +
        'constructor may not have run',
    );
  }
  return r;
}

/** @internal */
export function setNapiMesh(host: object, napi: NapiNetMesh): void {
  napiMeshes.set(host, napi);
}

/**
 * The native mesh behind `mesh`: a `MeshNode`'s registered handle, or
 * `mesh` itself when it is already native. Lets a module accept either
 * form without a runtime import of `mesh.ts` for an `instanceof` check;
 * `cortex.ts` uses it and imports `MeshNode` as a type only. (The
 * `instanceof` pattern in `aggregator.ts` works too; this keeps the
 * low-level storage module independent of the mesh module at runtime.)
 *
 * @internal
 */
export function napiMeshOf(mesh: object): NapiNetMesh {
  return napiMeshes.get(mesh) ?? (mesh as NapiNetMesh);
}

/** @internal */
export function getNapiMesh(host: object): NapiNetMesh {
  const r = napiMeshes.get(host);
  if (!r) {
    throw new Error(
      'internal: no NAPI mesh registered for this MeshNode — ' +
        'constructor may not have run',
    );
  }
  return r;
}

/**
 * The native org client behind any of the three org-client forms: the SDK's
 * `OrgClient` (`.typed.raw`), a `TypedOrgClient` (`.raw`), or the native
 * client itself; `null` stays `null`. By shape rather than `instanceof`, so
 * `mesh.ts` can use it without a runtime import of `org/index.ts` (which
 * imports `mesh.ts`).
 *
 * @internal
 */
export function nativeOrgClientOf(org: unknown): unknown {
  if (org === null || org === undefined) return null;
  if (typeof org !== 'object') {
    throw new TypeError(
      `setA2aOrgCaller: expected an OrgClient, a TypedOrgClient, the native client or null, got ${typeof org}`,
    );
  }
  const o = org as { typed?: unknown; raw?: unknown };
  // A wrapper whose inner handle is missing is a broken client, not a
  // native one: refuse it here with a clear message rather than handing it
  // to the native boundary as if it were the client.
  if ('typed' in o) {
    const raw = (o.typed as { raw?: unknown } | null | undefined)?.raw;
    if (raw === null || raw === undefined) {
      throw new TypeError('setA2aOrgCaller: this OrgClient has no native client (typed.raw is missing)');
    }
    return raw;
  }
  if ('raw' in o) {
    if (o.raw === null || o.raw === undefined) {
      throw new TypeError('setA2aOrgCaller: this TypedOrgClient has no native client (raw is missing)');
    }
    return o.raw;
  }
  return org;
}

/**
 * Flatten a daemon instance into the plain object the native bridge
 * destructures, binding every method to the instance.
 *
 * The napi bridges read `process` / `snapshot` / … off the object with
 * `get_named_property` and later invoke them through a threadsafe
 * function whose receiver is `undefined`. A class-based daemon whose
 * methods touch `this` (the shape the groups docs show) therefore threw
 * `TypeError` on every event on any path that handed native the raw
 * instance — migration-in, group spawn, MeshOS registration — while the
 * same class worked under `spawn()`, which already bound (SDK audit
 * 2026-10-11). Methods live on the prototype, so a spread would drop
 * them; each named key is read through the instance instead.
 */
export function bindDaemonObject(
  instance: object,
  keys: readonly string[],
): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  const src = instance as Record<string, unknown>;
  for (const key of keys) {
    const value = src[key];
    if (typeof value === 'function') {
      out[key] = (value as (...args: unknown[]) => unknown).bind(instance);
    } else if (value !== undefined) {
      out[key] = value;
    }
  }
  return out;
}

/**
 * Default sink for a throwing `MeshNode.onStreamData` handler: a process
 * warning, never an exception escaping into the native callback (where napi
 * turns it into a fatal `uncaughtException`). SDK audit 2026-10-11.
 *
 * @internal
 */
export function reportHandlerError(error: unknown): void {
  const message = error instanceof Error ? error.stack ?? error.message : String(error);
  process.emitWarning(`stream handler threw: ${message}`, 'NetStreamHandlerError');
}

/**
 * Run a user handler so that neither a synchronous throw nor a rejected
 * promise escapes: both go to `onError`, and an `onError` that throws is
 * swallowed. A plain `try/catch` caught only the throw — an `async`
 * handler's rejection became an unhandled rejection, which ends the
 * process under Node's default `--unhandled-rejections=throw` (code
 * review 2026-10-11, TS-1).
 */
export function callIsolated(run: () => unknown, onError: (error: unknown) => void): void {
  const report = (error: unknown): void => {
    let sunk: unknown;
    try {
      sunk = onError(error);
    } catch {
      // An onError that itself throws must not escape either.
      return;
    }
    // An `async` onError that rejects must not escape as an unhandled
    // rejection either (cubic review of PR #1228).
    consumeRejection(sunk);
  };
  let result: unknown;
  try {
    result = run();
  } catch (error) {
    report(error);
    return;
  }
  if (result !== null && (typeof result === 'object' || typeof result === 'function')) {
    try {
      // The `then` read is inside the try: a thenable whose `then` getter
      // throws must be reported, not escape (cubic review of PR #1228).
      const then = (result as { then?: unknown }).then;
      if (typeof then === 'function') {
        then.call(result, undefined, report);
      }
    } catch (error) {
      report(error);
    }
  }
}

/** Swallow a rejection of `value` if it is a thenable; never throws. */
function consumeRejection(value: unknown): void {
  if (value === null || (typeof value !== 'object' && typeof value !== 'function')) return;
  try {
    const then = (value as { then?: unknown }).then;
    if (typeof then === 'function') {
      then.call(value, undefined, () => {
        // Deliberately ignored: the error sink itself failed.
      });
    }
  } catch {
    // A throwing `then` getter on the sink's result is ignored too.
  }
}

/**
 * `JSON.parse` that keeps full-range integers: an integer literal outside
 * `Number.MAX_SAFE_INTEGER` comes back as a `bigint` instead of a silently
 * rounded `number`. Everything else matches `JSON.parse`.
 *
 * So one field can be a `number` in one record and a `bigint` in the next,
 * by magnitude. Compare ids through `BigInt(x)`, and give `JSON.stringify`
 * a replacer (`(_, v) => typeof v === 'bigint' ? v.toString() : v`) — a
 * `bigint` anywhere makes the bare call throw.
 *
 * The native layer serializes u64 node ids, daemon origin hashes and epoch
 * ids as JSON numbers, and those are mostly > 2^53: plain `JSON.parse` rounded
 * them by up to ~2^11, so an id read from a deck snapshot named the wrong
 * daemon and never compared equal to `mesh.nodeId()` (SDK audit 2026-10-11).
 * Node 20 has no reviver source-text access, hence a small parser.
 */
export function parseJsonLossless(text: string): unknown {
  // Any integer of up to 15 digits is exact as a `number`, so without a
  // longer run of digits there is nothing to lose.
  if (!/\d{16}/.test(text)) return JSON.parse(text) as unknown;

  // Character codes and slices, not one-character strings and a `JSON.parse`
  // per string: a deck snapshot is parsed on every refresh.
  const end = text.length;
  let i = 0;
  const fail = (what: string): never => {
    throw new SyntaxError(`parseJsonLossless: ${what} at position ${i}`);
  };
  /** Skip whitespace; the code of the next character, `NaN` at the end. */
  const next = (): number => {
    let c = text.charCodeAt(i);
    while (c === 0x20 || c === 0x0a || c === 0x0d || c === 0x09) c = text.charCodeAt(++i);
    return c;
  };
  const value = (): unknown => {
    const c = next();
    if (c === QUOTE) return str();
    if (c === OPEN_BRACE) {
      i += 1;
      const obj: Record<string, unknown> = {};
      if (next() === CLOSE_BRACE) {
        i += 1;
        return obj;
      }
      for (;;) {
        if (next() !== QUOTE) fail('expected a string key');
        const key = str();
        if (next() !== COLON) fail("expected ':'");
        i += 1;
        const v = value();
        if (key === '__proto__') {
          // An own property, as `JSON.parse` makes it — plain assignment
          // would swap the object's prototype (code review 2026-10-11, TS-2).
          Object.defineProperty(obj, key, { value: v, writable: true, enumerable: true, configurable: true });
        } else {
          obj[key] = v;
        }
        const after = next();
        if (after !== COMMA && after !== CLOSE_BRACE) fail("expected ',' or '}'");
        i += 1;
        if (after === CLOSE_BRACE) return obj;
      }
    }
    if (c === OPEN_BRACKET) {
      i += 1;
      const arr: unknown[] = [];
      if (next() === CLOSE_BRACKET) {
        i += 1;
        return arr;
      }
      for (;;) {
        arr.push(value());
        const after = next();
        if (after !== COMMA && after !== CLOSE_BRACKET) fail("expected ',' or ']'");
        i += 1;
        if (after === CLOSE_BRACKET) return arr;
      }
    }
    if (c === MINUS || isDigit(c)) return num();
    if (text.startsWith('true', i)) {
      i += 4;
      return true;
    }
    if (text.startsWith('false', i)) {
      i += 5;
      return false;
    }
    if (text.startsWith('null', i)) {
      i += 4;
      return null;
    }
    return fail('unexpected token');
  };
  const str = (): string => {
    const start = i;
    let plain = true;
    for (;;) {
      const c = text.charCodeAt(++i);
      if (c === QUOTE) break;
      if (c === BACKSLASH) {
        plain = false;
        i += 1;
      } else if (c < 0x20) {
        plain = false;
      }
      if (i >= end) fail('unterminated string');
    }
    i += 1;
    // `JSON.parse` decodes the escapes, and refuses a bad one or a raw
    // control character.
    return plain ? text.slice(start + 1, i - 1) : (JSON.parse(text.slice(start, i)) as string);
  };
  const digits = (): void => {
    if (!isDigit(text.charCodeAt(i))) fail('expected a digit');
    while (isDigit(text.charCodeAt(i))) i += 1;
  };
  const num = (): number | bigint => {
    const start = i;
    if (text.charCodeAt(i) === MINUS) i += 1;
    // A leading zero stands alone; a digit after it is left over, and fails.
    if (text.charCodeAt(i) === ZERO) i += 1;
    else digits();
    let integer = true;
    if (text.charCodeAt(i) === DOT) {
      integer = false;
      i += 1;
      digits();
    }
    if ((text.charCodeAt(i) | 0x20) === LOWER_E) {
      integer = false;
      i += 1;
      const sign = text.charCodeAt(i);
      if (sign === PLUS || sign === MINUS) i += 1;
      digits();
    }
    const literal = text.slice(start, i);
    const asNumber = Number(literal);
    return integer && !Number.isSafeInteger(asNumber) ? BigInt(literal) : asNumber;
  };
  const out = value();
  next();
  if (i !== end) fail('trailing characters');
  return out;
}

const QUOTE = 0x22;
const PLUS = 0x2b;
const COMMA = 0x2c;
const MINUS = 0x2d;
const DOT = 0x2e;
const ZERO = 0x30;
const COLON = 0x3a;
const OPEN_BRACKET = 0x5b;
const BACKSLASH = 0x5c;
const CLOSE_BRACKET = 0x5d;
const LOWER_E = 0x65;
const OPEN_BRACE = 0x7b;
const CLOSE_BRACE = 0x7d;

function isDigit(code: number): boolean {
  return code >= ZERO && code <= 0x39;
}
