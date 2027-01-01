// SPDX-License-Identifier: MIT OR Apache-2.0
import { describe, expect, it, vi } from "vitest";
import { type ClientOptions, ForwardError, ServerlessClient } from "../src/index.js";
import { fromHex } from "../src/contract.js";
import { replyTranscript, requestTranscript, sign, signingKey, verify, verifyingKey } from "../src/signing.js";
import { bytes, fixture, ORG } from "./fixture.js";

const forward = { url: "https://forward.example", key: fixture.forward_key };
const workload = { deployment: fixture.deployment, workloadKey: fixture.workload_seed };
const call = { organization: ORG, capability: "orders.read", payload: bytes("hi") };

type Answer = { status?: number; body?: unknown; text?: string; raw?: Uint8Array<ArrayBuffer>; seed?: string; nonce?: string; signature?: string | null };

/** A forward that answers once, signed as a real one would unless told otherwise. */
function client(answer: Answer | (() => Promise<Response>), options: Partial<ClientOptions> = {}) {
  const fetch = vi.fn(async (_url: string | URL | Request, init?: RequestInit) => {
    if (typeof answer === "function") return answer();
    const status = answer.status ?? 200;
    const sent = answer.raw ?? bytes(answer.text ?? JSON.stringify(answer.body));
    const nonce = answer.nonce ?? new Headers(init?.headers).get("x-net-nonce")!;
    const signed = await replyTranscript(fromHex(forward.key, 32)!, fromHex(nonce, 16)!, status, sent);
    const signature = answer.signature === undefined ? await sign(await signingKey(answer.seed ?? fixture.forward_seed), signed) : answer.signature;
    return new Response(sent, { status, headers: signature === null ? {} : { "x-net-signature": signature } });
  });
  return { fetch, client: new ServerlessClient({ forward, credential: workload, fetch: fetch as typeof globalThis.fetch, ...options }) };
}

describe("what is sent", () => {
  it("is signed over what goes out", async () => {
    const { client: it, fetch } = client({ body: { outcome: "ok", payload_b64: "eW8=" } }, { now: () => 1234 });
    expect(await it.invoke({ ...call, deadlineMs: 50 })).toEqual({ outcome: "ok", payload: bytes("yo") });
    const [url, init] = fetch.mock.calls[0]!;
    expect(url).toBe("https://forward.example/v1/invoke");
    expect(init?.redirect).toBe("error");
    const body = new Uint8Array(init!.body as Uint8Array<ArrayBuffer>);
    expect(JSON.parse(new TextDecoder().decode(body))).toEqual({
      contract: 1,
      call_shape: "unary",
      organization: ORG,
      capability: "orders.read",
      deadline_ms: 50,
      payload_b64: "aGk=",
    });
    const headers = new Headers(init?.headers);
    expect(headers.get("authorization")).toBeNull();
    const message = await requestTranscript({
      forward: fromHex(forward.key, 32)!,
      deployment: headers.get("x-net-deployment")!,
      method: "POST",
      path: "/v1/invoke",
      timestamp: 1234,
      nonce: fromHex(headers.get("x-net-nonce")!, 16)!,
      body,
    });
    const key = await verifyingKey(fromHex(fixture.workload_key, 32)!);
    expect(await verify(key, message, headers.get("x-net-signature"))).toBe(true);
  });

  it("carries a token and no signature, or a signature and no token", async () => {
    const { client: it, fetch } = client({ body: { outcome: "ok", payload_b64: "" } }, { credential: { token: fixture.token.text } });
    await it.invoke(call);
    await it.invoke(call);
    const [first, second] = fetch.mock.calls.map(([, init]) => new Headers(init?.headers));
    expect(first!.get("authorization")).toBe(`Bearer ${fixture.token.text}`);
    for (const name of ["x-net-deployment", "x-net-timestamp", "x-net-signature"]) expect(first!.get(name)).toBeNull();
    expect(first!.get("x-net-nonce")).not.toBe(second!.get("x-net-nonce"));
  });

  it("is nothing at all if it could not be right", async () => {
    const { client: it, fetch } = client({ body: {} }, { maxPayloadBytes: 2 });
    for (const bad of [{ organization: "x" }, { capability: "Orders" }, { deadlineMs: 0 }, { deadlineMs: 300_001 }, { deadlineMs: 1.5 }]) {
      expect(await it.invoke({ ...call, ...bad })).toEqual({ outcome: "refused", code: "malformed" });
    }
    expect(await it.invoke({ ...call, payload: bytes("abc") })).toEqual({ outcome: "refused", code: "too_large" });
    expect(fetch).not.toHaveBeenCalled();
  });
});

describe("what comes back", () => {
  it("is each outcome as the forward says it", async () => {
    for (const body of [
      { outcome: "refused", code: "quota" },
      { outcome: "denied", reason: "denied" },
      { outcome: "app_error", code: 0x8000, message: "no such order" },
      { outcome: "unknown", reason: "connection_lost" },
    ]) {
      expect(await client({ status: 503, body }).client.invoke(call)).toEqual(body);
    }
  });

  it("is not believed unless the pinned forward signed it for this request", async () => {
    const body = { outcome: "refused", code: "scope" };
    const lies: Answer[] = [
      { body, signature: null },
      { body, seed: fixture.workload_seed },
      { body, nonce: "00".repeat(16) },
      { body: { outcome: "maybe" } },
      { body: { outcome: "refused", code: "because" } },
      { body: { outcome: "ok" } },
      { text: "not json" },
      { text: "null" },
      // Signed, and no text at all.
      { raw: new Uint8Array([0x22, 0xff, 0x22]) },
    ];
    for (const lie of lies) {
      const { client: it, fetch } = client(lie);
      expect(await it.invoke(call), JSON.stringify(lie)).toEqual({ outcome: "unknown", reason: "bad_reply" });
      expect(fetch).toHaveBeenCalledTimes(1);
    }
  });

  it("is given up on once it is too long", async () => {
    const { client: it } = client({ text: " ".repeat(20_000) }, { maxPayloadBytes: 10 });
    expect(await it.invoke(call)).toEqual({ outcome: "unknown", reason: "bad_reply" });
  });
});

describe("a call whose end nobody saw", () => {
  it("is unknown and is not sent again", async () => {
    const { client: it, fetch } = client(async () => {
      throw new TypeError("fetch failed");
    });
    expect(await it.invoke(call)).toEqual({ outcome: "unknown", reason: "connection_lost" });
    expect(fetch).toHaveBeenCalledTimes(1);
  });

  it("is unknown when the caller stops waiting", async () => {
    const stop = new AbortController();
    const hang: typeof fetch = (_url, init) =>
      new Promise((_, reject) => {
        init?.signal?.addEventListener("abort", () => reject(init.signal?.reason));
        queueMicrotask(() => stop.abort());
      });
    const it = new ServerlessClient({ forward, credential: workload, fetch: hang });
    expect(await it.invoke({ ...call, signal: stop.signal })).toEqual({ outcome: "unknown", reason: "aborted" });
  });
});

describe("registrations and tokens", () => {
  it("returns what the forward recorded", async () => {
    const warnings = [{ deployment: "orders", what: "certificate", expires_at: 9, renew_with: "net org" }];
    const { client: it, fetch } = client({ body: { outcome: "ok", generation: 2, lease_until: 5, warnings } });
    const at = { capability: "orders.read", endpoint: "https://x.example.com/", access: "same_org" } as const;
    expect(await it.register(at)).toEqual({ generation: 2, lease_until: 5, warnings });
    const sent = JSON.parse(new TextDecoder().decode(fetch.mock.calls[0]![1]!.body as Uint8Array)) as unknown;
    expect(sent).toEqual({ contract: 1, ...at, replaces_generation: 0 });
  });

  it("throws the reason, with the generation to name instead", async () => {
    const { client: it } = client({ status: 409, body: { outcome: "refused", code: "stale_generation", current_generation: 7 } });
    const error = await it.renew({ capability: "orders.read", generation: 6 }).catch((e: unknown) => e);
    expect(error).toBeInstanceOf(ForwardError);
    expect(error).toMatchObject({ code: "stale_generation", currentGeneration: 7 });
  });

  it("does not claim a refusal that it cannot check", async () => {
    const { client: it } = client({ body: { outcome: "refused", code: "scope" }, signature: null });
    await expect(it.withdraw({ capability: "a", generation: 1 })).rejects.toMatchObject({ code: "unknown" });
  });
});

describe("options", () => {
  it("refuses what would send a credential to the wrong place", () => {
    const make = (url: string) => new ServerlessClient({ forward: { ...forward, url }, credential: workload });
    for (const url of ["http://forward.example", "https://u:p@forward.example", "https://forward.example/x", "https://forward.example/?a"]) {
      expect(() => make(url), url).toThrow(TypeError);
    }
    expect(() => make("http://127.0.0.1:8443")).not.toThrow();
    expect(() => new ServerlessClient({ forward, credential: { token: "nsb1.short" } })).toThrow(TypeError);
  });
});
