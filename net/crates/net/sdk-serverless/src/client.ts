// SPDX-License-Identifier: MIT OR Apache-2.0
import * as c from "./contract.js";
import { newNonce, replyTranscript, requestTranscript, sign, signingKey, verify, verifyingKey } from "./signing.js";

/** What became of an invocation. Nothing here ever sends one twice. */
export type Outcome =
  /** It ran. */
  | { outcome: "ok"; payload: Uint8Array<ArrayBuffer> }
  /** It was not dispatched, so it did not run. */
  | { outcome: "refused"; code: c.Code }
  /** The provider did not admit the caller, so it did not run. */
  | { outcome: "denied"; reason: "denied" | "not_supported" | "unavailable" }
  /** It ran, and the provider's code failed. */
  | { outcome: "app_error"; code: number; message: string }
  /** It may or may not have run. Repeat it only if running it twice does no harm. */
  | { outcome: "unknown"; reason: "timeout" | "connection_lost" | "bad_reply" | "aborted" };

export interface ClientOptions {
  /** The forward this client talks to. The key pins it: a reply that it did not sign is not believed. */
  forward: { url: string; key: string };
  /** A deployment's workload key, or a bearer token. */
  credential: { deployment: string; workloadKey: string } | { token: string };
  /** The bound on a payload. The forward has its own. */
  maxPayloadBytes?: number;
  fetch?: typeof fetch;
  now?: () => number;
}

export interface Invocation {
  /** Whose provider has to answer. */
  organization: string;
  capability: string;
  payload: Uint8Array;
  /** All the time there is, to the provider and back. */
  deadlineMs?: number;
  /** Stop waiting. What already runs may run on. */
  signal?: AbortSignal;
}

/** A certificate or grant of this deployment that runs out soon. Somebody has to renew it. */
export interface Warning {
  deployment: string;
  what: string;
  expires_at: number;
  renew_with: string;
}

export interface Registration {
  generation: number;
  /** When it ends unless it is renewed, Unix milliseconds. */
  lease_until: number;
  /** Not empty once two thirds of a certificate's or a grant's life are over. */
  warnings: Warning[];
}

/** An operation other than `invoke` that did not succeed. */
export class ForwardError extends Error {
  constructor(
    /** Why it was refused, or `unknown` if it may have been done. */
    readonly code: c.Code | "unknown",
    /** With `stale_generation`: the one to name instead. */
    readonly currentGeneration?: number,
  ) {
    super(code === "unknown" ? "no answer that this forward signed" : `the forward refused: ${code}`);
    this.name = "ForwardError";
  }
}

type Lost = "timeout" | "connection_lost" | "bad_reply" | "aborted";
type Reply = { status: number; body: Record<string, unknown> } | { lost: Lost };

// The forward answers by the deadline. This is for the way back.
const GRACE_MS = 2_000;
const CONTROL_DEADLINE_MS = 15_000;

const utf8 = new TextEncoder();
const fromUtf8 = new TextDecoder("utf-8", { fatal: true });

/** Calls the mesh through one forward. Make one and keep it: it holds no connection. */
export class ServerlessClient {
  readonly #url: string;
  readonly #forward: Uint8Array<ArrayBuffer>;
  readonly #options: ClientOptions;
  readonly #payloadBytes: number;
  #keys: Promise<[Awaited<ReturnType<typeof verifyingKey>>, Awaited<ReturnType<typeof signingKey>> | undefined]> | undefined;

  constructor(options: ClientOptions) {
    const url = new URL(options.forward.url);
    const local = ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname);
    if (url.protocol !== "https:" && !(url.protocol === "http:" && local)) {
      throw new TypeError("the forward's URL has to be https");
    }
    if (url.pathname !== "/" || url.search || url.hash || url.username || url.password) {
      throw new TypeError("the forward's URL is an origin: no path, query or user");
    }
    const key = c.fromHex(options.forward.key, 32);
    if (key === undefined) throw new TypeError("the forward's key is 64 lower-case hex digits");
    if ("deployment" in options.credential) {
      if (!c.isLabel(options.credential.deployment)) throw new TypeError("not a deployment label");
      if (!c.isKey(options.credential.workloadKey)) throw new TypeError("a workload key is 64 lower-case hex digits");
    } else if (!/^nsb1\.[A-Za-z0-9_-]{43}\.[A-Za-z0-9_-]{43}$/.test(options.credential.token)) {
      throw new TypeError("not a bearer token");
    }
    const payloadBytes = options.maxPayloadBytes ?? c.DEFAULT_PAYLOAD_BYTES;
    if (!Number.isInteger(payloadBytes) || payloadBytes < 0 || payloadBytes > c.MAX_PAYLOAD_BYTES) {
      throw new TypeError(`maxPayloadBytes is at most ${c.MAX_PAYLOAD_BYTES}`);
    }
    this.#url = url.origin;
    this.#forward = key;
    this.#options = options;
    this.#payloadBytes = payloadBytes;
  }

  /** Invoke a capability of any provider that `organization` has for it. */
  async invoke(call: Invocation): Promise<Outcome> {
    const deadlineMs = call.deadlineMs ?? c.DEFAULT_DEADLINE_MS;
    if (
      !c.isKey(call.organization) ||
      !c.isCapability(call.capability) ||
      !Number.isInteger(deadlineMs) ||
      deadlineMs < 1 ||
      deadlineMs > c.MAX_DEADLINE_MS
    ) {
      return { outcome: "refused", code: "malformed" };
    }
    if (call.payload.length > this.#payloadBytes) return { outcome: "refused", code: "too_large" };
    const reply = await this.#post(
      "/v1/invoke",
      {
        call_shape: c.UNARY,
        organization: call.organization,
        capability: call.capability,
        deadline_ms: deadlineMs,
        payload_b64: c.toBase64(call.payload),
      },
      deadlineMs + GRACE_MS,
      call.signal,
    );
    if ("lost" in reply) return { outcome: "unknown", reason: reply.lost };
    return readOutcome(reply.body, this.#payloadBytes) ?? { outcome: "unknown", reason: "bad_reply" };
  }

  /** How many providers there are, how many this caller may invoke, and how many of those are connected. */
  async query(organization: string, capability: string): Promise<{ found: number; callable: number; connected: number }> {
    const body = await this.#control("/v1/query", { organization, capability });
    return { found: integer(body["found"]), callable: integer(body["callable"]), connected: integer(body["connected"]) };
  }

  /**
   * Offer a capability at `endpoint`. `replacesGeneration` is the generation this replaces, or 0. It stands until
   * the lease runs out, so renew it on a schedule and not only when you deploy.
   */
  async register(r: {
    capability: string;
    endpoint: string;
    access: c.Access;
    replacesGeneration?: number;
    leaseSeconds?: number;
  }): Promise<Registration> {
    return registration(
      await this.#control("/v1/registrations/put", {
        capability: r.capability,
        endpoint: r.endpoint,
        access: r.access,
        replaces_generation: r.replacesGeneration ?? 0,
        ...(r.leaseSeconds === undefined ? {} : { lease_seconds: r.leaseSeconds }),
      }),
    );
  }

  /** Extend a registration. One that ran out, or was replaced, cannot be extended. */
  async renew(r: { capability: string; generation: number; leaseSeconds?: number }): Promise<Registration> {
    return registration(
      await this.#control("/v1/registrations/renew", {
        capability: r.capability,
        generation: r.generation,
        ...(r.leaseSeconds === undefined ? {} : { lease_seconds: r.leaseSeconds }),
      }),
    );
  }

  /** End a registration. */
  async withdraw(r: { capability: string; generation: number }): Promise<void> {
    await this.#control("/v1/registrations/withdraw", { capability: r.capability, generation: r.generation });
  }

  /** Make a bearer token that allows no more than this client's credential does. It is shown this once. */
  async delegate(scope: c.Scope): Promise<string> {
    const { token } = await this.#control("/v1/tokens/delegate", { scope });
    if (typeof token !== "string") throw new ForwardError("unknown");
    return token;
  }

  async #control(path: string, fields: object): Promise<Record<string, unknown>> {
    const reply = await this.#post(path, fields, CONTROL_DEADLINE_MS, undefined);
    if ("lost" in reply) throw new ForwardError("unknown");
    const { body } = reply;
    if (body["outcome"] === "ok") return body;
    if (body["outcome"] !== "refused" || !c.isCode(body["code"])) throw new ForwardError("unknown");
    const current = body["current_generation"];
    throw new ForwardError(body["code"], typeof current === "number" ? current : undefined);
  }

  /** Post once. The reply is the forward's own, or there is none. */
  async #post(path: string, fields: object, timeoutMs: number, signal: AbortSignal | undefined): Promise<Reply> {
    const { credential } = this.#options;
    this.#keys ??= Promise.all([
      verifyingKey(this.#forward),
      "workloadKey" in credential ? signingKey(credential.workloadKey) : undefined,
    ]);
    const [forwardKey, workloadKey] = await this.#keys;
    const body = utf8.encode(JSON.stringify({ contract: c.CONTRACT, ...fields }));
    const nonce = newNonce();
    const headers: Record<string, string> = {
      "content-type": "application/json",
      [c.H_FORWARD]: c.toHex(this.#forward),
      [c.H_NONCE]: c.toHex(nonce),
    };
    if ("token" in credential) {
      headers["authorization"] = `Bearer ${credential.token}`;
    } else if (workloadKey !== undefined) {
      const { deployment } = credential;
      const timestamp = (this.#options.now ?? Date.now)();
      headers[c.H_DEPLOYMENT] = deployment;
      headers[c.H_TIMESTAMP] = String(timestamp);
      headers[c.H_SIGNATURE] = await sign(
        workloadKey,
        await requestTranscript({ forward: this.#forward, deployment, method: "POST", path, timestamp, nonce, body }),
      );
    }

    const timeout = AbortSignal.timeout(timeoutMs);
    const stop = signal === undefined ? timeout : AbortSignal.any([timeout, signal]);
    try {
      const response = await (this.#options.fetch ?? fetch)(this.#url + path, {
        method: "POST",
        headers,
        body,
        // A redirect would carry the credential somewhere else.
        redirect: "error",
        signal: stop,
      });
      const bytes = await c.readBounded(response.body, c.bodyBytes(this.#payloadBytes));
      if (bytes === undefined) return { lost: "bad_reply" };
      const signed = await replyTranscript(this.#forward, nonce, response.status, bytes);
      if (!(await verify(forwardKey, signed, response.headers.get(c.H_SIGNATURE)))) return { lost: "bad_reply" };
      const value = readJson(bytes);
      if (typeof value !== "object" || value === null) return { lost: "bad_reply" };
      return { status: response.status, body: value as Record<string, unknown> };
    } catch {
      if (signal?.aborted === true) return { lost: "aborted" };
      if (timeout.aborted) return { lost: "timeout" };
      return { lost: "connection_lost" };
    }
  }
}

/** What is in `bytes`, or nothing if that is no text or no JSON. */
function readJson(bytes: Uint8Array): unknown {
  try {
    return JSON.parse(fromUtf8.decode(bytes));
  } catch {
    return undefined;
  }
}

function integer(value: unknown): number {
  if (!Number.isSafeInteger(value) || (value as number) < 0) throw new ForwardError("unknown");
  return value as number;
}

function registration(body: Record<string, unknown>): Registration {
  const warnings = body["warnings"];
  if (!Array.isArray(warnings)) throw new ForwardError("unknown");
  return {
    generation: integer(body["generation"]),
    lease_until: integer(body["lease_until"]),
    warnings: warnings as Warning[],
  };
}

function readOutcome(body: Record<string, unknown>, payloadBytes: number): Outcome | undefined {
  const { outcome, code, reason, message, payload_b64: payload } = body;
  switch (outcome) {
    case "ok": {
      const bytes = typeof payload === "string" ? c.fromBase64(payload, payloadBytes) : "malformed";
      return typeof bytes === "string" ? undefined : { outcome, payload: bytes };
    }
    case "refused":
      return c.isCode(code) ? { outcome, code } : undefined;
    case "denied":
      return reason === "denied" || reason === "not_supported" || reason === "unavailable" ? { outcome, reason } : undefined;
    case "app_error":
      return typeof code === "number" && typeof message === "string" ? { outcome, code, message } : undefined;
    case "unknown":
      return reason === "timeout" || reason === "connection_lost" || reason === "bad_reply" ? { outcome, reason } : undefined;
    default:
      return undefined;
  }
}
