// SPDX-License-Identifier: MIT OR Apache-2.0
import * as c from "./contract.js";
import { deliveryTranscript, verify, verifyingKey } from "./signing.js";

export interface Context {
  /**
   * Names this call. The platform or somebody who can read the delivery could bring it to another instance again
   * within half a minute, so a handler with effects should recognize a repeat by this.
   */
  callId: string;
  capability: string;
  caller: c.Caller;
  /**
   * When the caller has stopped waiting for sure, Unix milliseconds. This is up to 10 s after the deadline that it
   * named, because its clock may be that far behind.
   */
  deadlineAt: number;
  /** Aborts at `deadlineAt`. */
  signal: AbortSignal;
}

export type Capability = (payload: Uint8Array<ArrayBuffer>, context: Context) => Promise<Uint8Array> | Uint8Array;

/** Throw this to tell the caller what went wrong. Any other error is reported only as a failure. */
export class AppError extends Error {
  constructor(
    /** An application status, 0x8000 to 0xFFFF without 0xF500 to 0xF50F. */
    readonly code: number,
    message: string,
  ) {
    super(message);
    this.name = "AppError";
  }
}

export interface HandlerOptions {
  /** The only forward whose deliveries are accepted. */
  forwardKey: string;
  /** This deployment's label. */
  deployment: string;
  capabilities: Record<string, Capability>;
  maxPayloadBytes?: number;
  /** Told of errors that the caller is only told happened. */
  onError?: (error: unknown, callId: string) => void;
  now?: () => number;
}

const MESSAGE_LIMIT = 1_000;
const DELIVERY = ["contract", "call_shape", "deployment", "capability", "generation", "call_id", "deadline_at", "caller", "payload_b64"];
const CALLER = ["entity", "acting_org", "provider_org", "provider"];
const utf8 = new TextEncoder();
const fromUtf8 = new TextDecoder("utf-8", { fatal: true });

/**
 * A web handler for the deliveries of one forward. It checks that the forward signed the delivery, for this
 * deployment and just now, before it runs any of `capabilities`.
 */
export function createHandler(options: HandlerOptions): (request: Request) => Promise<Response> {
  const forward = c.fromHex(options.forwardKey, 32);
  if (forward === undefined) throw new TypeError("the forward's key is 64 lower-case hex digits");
  if (!c.isLabel(options.deployment)) throw new TypeError("not a deployment label");
  const capabilities = new Map(Object.entries(options.capabilities));
  for (const name of capabilities.keys()) {
    if (!c.isCapability(name)) throw new TypeError(`not a capability name: ${name}`);
  }
  const payloadBytes = options.maxPayloadBytes ?? c.DEFAULT_PAYLOAD_BYTES;
  if (!Number.isInteger(payloadBytes) || payloadBytes < 0 || payloadBytes > c.MAX_PAYLOAD_BYTES) {
    throw new TypeError(`maxPayloadBytes is at most ${c.MAX_PAYLOAD_BYTES}`);
  }
  const now = options.now ?? Date.now;
  const seen = new Map<string, number>();
  let key: ReturnType<typeof verifyingKey> | undefined;

  /** Whether this nonce is new here. In insertion order the oldest come first, and they are forgotten first. */
  function remember(nonce: string, until: number, at: number): "new" | "replayed" | "busy" {
    for (const [old, end] of seen) {
      if (end >= at) break;
      seen.delete(old);
    }
    if (seen.has(nonce)) return "replayed";
    if (seen.size >= c.MAX_REMEMBERED_NONCES) {
      // They come almost in the order in which they were signed. One that did not can hide others behind it.
      for (const [old, end] of seen) if (end < at) seen.delete(old);
      if (seen.size >= c.MAX_REMEMBERED_NONCES) return "busy";
    }
    seen.set(nonce, until);
    return "new";
  }

  async function check(request: Request): Promise<c.Delivery & { payload: Uint8Array<ArrayBuffer>; run: Capability } | c.Code> {
    if (request.method !== "POST") return "not_found";
    const body = await c.readBounded(request.body, c.bodyBytes(payloadBytes));
    if (body === undefined) return "too_large";
    const header = (name: string) => request.headers.get(name) ?? "";
    if (header(c.H_FORWARD) !== options.forwardKey) return "wrong_forward";
    const nonce = c.fromHex(header(c.H_NONCE), 16);
    const timestamp = Number(header(c.H_TIMESTAMP));
    if (nonce === undefined || !/^[0-9]{1,16}$/.test(header(c.H_TIMESTAMP)) || !Number.isSafeInteger(timestamp)) return "malformed";
    key ??= verifyingKey(forward!);
    const signed = await deliveryTranscript(forward!, options.deployment, timestamp, nonce, body);
    if (!(await verify(await key, signed, header(c.H_SIGNATURE)))) return "unauthenticated";
    // One reading of the clock for this and for what may be forgotten. With a second one, a delivery could still be
    // fresh by the first and its nonce forgotten by the other.
    const at = now();
    if (!c.isFresh(timestamp, at)) return "stale_request";

    let text: string;
    try {
      text = fromUtf8.decode(body);
    } catch {
      return "malformed";
    }
    const head = anyObject(text);
    if (head === undefined) return "malformed";
    if (head["contract"] !== c.CONTRACT) return "unsupported_contract";
    if (head["call_shape"] !== c.UNARY) return "unsupported_call_shape";
    const value = c.readObject(text, DELIVERY);
    if (
      value === undefined ||
      value["deployment"] !== options.deployment ||
      typeof value["capability"] !== "string" ||
      !Number.isSafeInteger(value["generation"]) ||
      (value["generation"] as number) < 0 ||
      typeof value["call_id"] !== "string" ||
      !/^[0-9a-f]{32}$/.test(value["call_id"]) ||
      !Number.isSafeInteger(value["deadline_at"]) ||
      !c.hasFields(value["caller"], CALLER) ||
      !Object.values(value["caller"]).every(c.isKey) ||
      typeof value["payload_b64"] !== "string" ||
      // `JSON.parse` keeps the last of two fields with one name. No value above has white space or needs an escape,
      // so what was read is what was written, or something was there twice.
      JSON.stringify(value) !== text.replace(/[ \t\r\n]/g, "")
    ) {
      return "malformed";
    }
    const delivery = value as unknown as c.Delivery;
    const run = capabilities.get(delivery.capability);
    if (run === undefined) return "not_found";
    const payload = c.fromBase64(delivery.payload_b64, payloadBytes);
    if (typeof payload === "string") return payload;
    if (delivery.deadline_at <= now()) return "deadline_too_short";
    // Last, and in one step with the decision to run.
    const known = remember(c.toHex(nonce), timestamp + c.MAX_AGE_MS, at);
    if (known !== "new") return known;
    return { ...delivery, payload, run };
  }

  return async (request) => {
    const delivery = await check(request);
    if (typeof delivery === "string") return answer({ outcome: "refused", call_id: "", code: delivery });
    const { call_id } = delivery;
    const stop = new AbortController();
    const timer = setTimeout(() => stop.abort(), delivery.deadline_at - now());
    try {
      const result = await delivery.run(delivery.payload, {
        callId: call_id,
        capability: delivery.capability,
        caller: delivery.caller,
        deadlineAt: delivery.deadline_at,
        signal: stop.signal,
      });
      if (!(result instanceof Uint8Array)) throw new TypeError("a capability has to return bytes");
      if (result.length > payloadBytes) throw new RangeError("the answer is larger than maxPayloadBytes");
      return answer({ outcome: "ok", call_id, payload_b64: c.toBase64(result) });
    } catch (error) {
      if (error instanceof AppError) {
        const code = isApplicationCode(error.code) ? error.code : c.HANDLER_FAILED;
        // Half of a character is not JSON to the forward, which then could not tell what happened.
        const message = error.message.slice(0, MESSAGE_LIMIT).toWellFormed();
        return answer({ outcome: "app_error", call_id, code, message });
      }
      // What went wrong may be nobody else's business.
      try {
        options.onError?.(error, call_id);
      } catch {
        // It is there to report. What the caller is told does not depend on whether it could.
      }
      return answer({ outcome: "app_error", call_id, code: c.HANDLER_FAILED, message: "the handler failed" });
    } finally {
      clearTimeout(timer);
    }
  };
}

function isApplicationCode(code: number): boolean {
  return Number.isInteger(code) && code >= 0x8000 && code <= 0xffff && !(code >= 0xf500 && code <= 0xf50f);
}

function anyObject(text: string): Record<string, unknown> | undefined {
  try {
    const value: unknown = JSON.parse(text);
    return typeof value === "object" && value !== null && !Array.isArray(value) ? (value as Record<string, unknown>) : undefined;
  } catch {
    return undefined;
  }
}

function answer(fields: object): Response {
  return new Response(utf8.encode(JSON.stringify({ contract: c.CONTRACT, ...fields })), {
    headers: { "content-type": "application/json", "cache-control": "no-store", [c.H_WRAPPER]: "1" },
  });
}
