// SPDX-License-Identifier: MIT OR Apache-2.0
import { describe, expect, it, vi } from "vitest";
import { AppError, type Capability, createHandler } from "../src/index.js";
import { createLambdaHandler } from "../src/lambda.js";
import { fromHex } from "../src/contract.js";
import { deliveryTranscript, sign, signingKey } from "../src/signing.js";
import { bytes, fixture, type Message } from "./fixture.js";

const { delivery } = fixture;
const call_id = "55".repeat(16);

function handler(run: Capability, extra: { maxPayloadBytes?: number; now?: () => number; onError?: () => void } = {}) {
  return createHandler({
    forwardKey: fixture.forward_key,
    deployment: fixture.deployment,
    capabilities: { "orders.read": run },
    now: () => delivery.now,
    ...extra,
  });
}

const request = (m: Pick<Message, "headers" | "body">) => new Request("https://fn.example/", { method: "POST", headers: m.headers, body: m.body });

describe("a delivery", () => {
  it("runs once, with the caller that the forward verified", async () => {
    const run = vi.fn<Capability>((payload) => payload);
    const handle = handler(run);
    const response = await handle(request(delivery));
    expect(response.headers.get("x-net-serverless")).toBe("1");
    expect(await response.json()).toEqual({ contract: 1, outcome: "ok", call_id, payload_b64: "eyJpZCI6N30=" });
    const [payload, context] = run.mock.calls[0]!;
    expect(payload).toEqual(bytes('{"id":7}'));
    expect(context).toMatchObject({ callId: call_id, capability: "orders.read", deadlineAt: delivery.now + 5_000, caller: { entity: "01".repeat(32) } });

    expect(await (await handle(request(delivery))).json()).toMatchObject({ outcome: "refused", code: "replayed" });
    expect(run).toHaveBeenCalledTimes(1);
  });

  it("does not run again at the very end of its time", async () => {
    let times = [delivery.now];
    const run = vi.fn<Capability>((payload) => payload);
    const handle = handler(run, { now: () => (times.length > 1 ? times.shift()! : times[0]!) });
    // Long enough a deadline that only its age can end it.
    const body = JSON.stringify({ ...(JSON.parse(delivery.body) as object), deadline_at: delivery.now + 60_000 });
    const nonce = new Uint8Array(16).fill(9);
    const message = await deliveryTranscript(fromHex(fixture.forward_key, 32)!, fixture.deployment, delivery.now, nonce, bytes(body));
    const headers = {
      "x-net-forward": fixture.forward_key,
      "x-net-nonce": "09".repeat(16),
      "x-net-timestamp": String(delivery.now),
      "x-net-signature": await sign(await signingKey(fixture.forward_seed), message),
    };
    const send = async () => (await handle(request({ headers, body }))).json();
    expect(await send()).toMatchObject({ outcome: "ok" });
    // The clock moves on while it is being checked.
    times = [delivery.now + 30_000, delivery.now + 30_001];
    expect(await send()).toMatchObject({ outcome: "refused", code: "replayed" });
    expect(run).toHaveBeenCalledTimes(1);
  });

  it("does not run if its deadline passes while it is read", async () => {
    const run = vi.fn<Capability>((payload) => payload);
    // Good when it is looked at first, and over when it would run.
    const times = [delivery.now, delivery.now + 5_000];
    const handle = handler(run, { now: () => (times.length > 1 ? times.shift()! : times[0]!) });
    expect(await (await handle(request(delivery))).json()).toMatchObject({ outcome: "refused", code: "deadline_too_short" });
    expect(run).not.toHaveBeenCalled();
  });

  it("has a generation that there can be", async () => {
    const run = vi.fn<Capability>((payload) => payload);
    const body = JSON.stringify({ ...(JSON.parse(delivery.body) as object), generation: -1 });
    const nonce = fromHex(delivery.headers["x-net-nonce"]!, 16)!;
    const message = await deliveryTranscript(fromHex(fixture.forward_key, 32)!, fixture.deployment, delivery.now, nonce, bytes(body));
    const headers = {
      ...delivery.headers,
      "x-net-timestamp": String(delivery.now),
      "x-net-signature": await sign(await signingKey(fixture.forward_seed), message),
    };
    expect(await (await handler(run)(request({ headers, body }))).json()).toMatchObject({ outcome: "refused", code: "malformed" });
    expect(run).not.toHaveBeenCalled();
  });

  it("is refused for its reason before anything runs", async () => {
    expect(fixture.refused_deliveries.length).toBeGreaterThan(15);
    for (const bad of fixture.refused_deliveries) {
      const run = vi.fn<Capability>((payload) => payload);
      const answer = await (await handler(run, { now: () => bad.now })(request(bad))).json();
      expect(answer, bad.name).toEqual({ contract: 1, outcome: "refused", call_id: "", code: bad.code });
      expect(run, bad.name).not.toHaveBeenCalled();
    }
  });

  it("is not read past its bound", async () => {
    const run = vi.fn<Capability>((payload) => payload);
    const small = handler(run, { maxPayloadBytes: 0 });
    const long = { ...delivery, body: " ".repeat(16 * 1024 + 1) };
    for (const message of [delivery, long]) {
      expect(await (await small(request(message))).json()).toMatchObject({ code: "too_large" });
    }
    expect(run).not.toHaveBeenCalled();
  });

  it("is refused when it is not a POST", async () => {
    const answer = await handler((p) => p)(new Request("https://fn.example/"));
    expect(await answer.json()).toMatchObject({ outcome: "refused", code: "not_found" });
  });

  it("is not run unchecked once the memory is full, and is again when it has room", async () => {
    let now = delivery.now;
    const handle = handler((p) => p, { now: () => now });
    const key = await signingKey(fixture.forward_seed);
    const send = async (i: number, ahead = 0) => {
      const stamp = now + ahead;
      const nonce = new Uint8Array(16);
      new DataView(nonce.buffer).setUint32(0, i);
      const body = JSON.stringify({ ...(JSON.parse(delivery.body) as object), deadline_at: now + 5_000 });
      const message = await deliveryTranscript(fromHex(fixture.forward_key, 32)!, fixture.deployment, stamp, nonce, bytes(body));
      const headers = {
        "x-net-forward": fixture.forward_key,
        "x-net-nonce": Buffer.from(nonce).toString("hex"),
        "x-net-timestamp": String(stamp),
        "x-net-signature": await sign(key, message),
      };
      return ((await (await handle(request({ headers, body }))).json()) as { outcome: string; code?: string });
    };
    // The first is from a clock that is ahead, so it is the last to be forgotten.
    expect(await send(0, 5_000)).toMatchObject({ outcome: "ok" });
    for (let i = 1; i < 16_384; i += 256) {
      const answers = await Promise.all(Array.from({ length: Math.min(256, 16_384 - i) }, (_, j) => send(i + j)));
      expect(answers.every((a) => a.outcome === "ok")).toBe(true);
    }
    expect(await send(20_000)).toMatchObject({ outcome: "refused", code: "busy" });
    now += 30_001;
    expect(await send(20_000)).toMatchObject({ outcome: "ok" });
  }, 60_000);
});

describe("a handler that fails", () => {
  const answer = async (run: Capability, onError = vi.fn()) => ({
    body: (await (await handler(run, { onError, maxPayloadBytes: 8 })(request(delivery))).json()) as unknown,
    onError,
  });

  it("tells the caller what it chose to tell", async () => {
    const { body, onError } = await answer(() => {
      throw new AppError(0x8002, "no such order");
    });
    expect(body).toEqual({ contract: 1, outcome: "app_error", call_id, code: 0x8002, message: "no such order" });
    expect(onError).not.toHaveBeenCalled();
  });

  it("does not cut a character in half", async () => {
    for (const text of ["x".repeat(999) + "😀", "\ud83d"]) {
      const { body } = await answer(() => {
        throw new AppError(0x8002, text);
      });
      const { message } = body as { message: string };
      expect(message.isWellFormed()).toBe(true);
      expect(message.length).toBe(Math.min(text.length, 1_000));
    }
  });

  it("keeps every other error to itself", async () => {
    const bad: Capability[] = [
      () => Promise.reject(new Error("password=hunter2")),
      () => "text" as unknown as Uint8Array,
      () => new Uint8Array(9),
    ];
    for (const run of bad) {
      const { body, onError } = await answer(run);
      expect(body).toEqual({ contract: 1, outcome: "app_error", call_id, code: 0x8001, message: "the handler failed" });
      expect(onError).toHaveBeenCalledTimes(1);
    }
  });

  it("is told of even if the report fails, too", async () => {
    const report = vi.fn(() => {
      throw new Error("no connection to the log");
    });
    const { body } = await answer(() => Promise.reject(new Error("x")), report);
    expect(body).toMatchObject({ outcome: "app_error", code: 0x8001 });
    expect(report).toHaveBeenCalledTimes(1);
  });

  it("cannot speak for the forward", async () => {
    for (const code of [0xf500, 0xf501, 0xf50f, 7, 0x10000, 0x8000 + 0.5]) {
      const { body } = await answer(() => {
        throw new AppError(code, "x");
      });
      expect(body).toMatchObject({ code: 0x8001 });
    }
  });

  it("is told when nobody waits any more", async () => {
    let at = delivery.now + 4_990;
    let resolve = () => {};
    const promise = new Promise<void>((done) => (resolve = done));
    const handle = handler(
      async (payload, { signal }) => {
        signal.addEventListener("abort", () => resolve());
        await promise;
        return payload;
      },
      { now: () => at++ },
    );
    expect(await (await handle(request(delivery))).json()).toMatchObject({ outcome: "ok" });
  });
});

describe("Lambda", () => {
  const event = (body: string, isBase64Encoded: boolean) => ({
    rawPath: "/",
    headers: delivery.headers,
    body,
    isBase64Encoded,
    requestContext: { http: { method: "POST" } },
  });
  const make = () =>
    createLambdaHandler({
      forwardKey: fixture.forward_key,
      deployment: fixture.deployment,
      capabilities: { "orders.read": (payload) => payload },
      now: () => delivery.now,
    });

  it("takes a function URL's event, encoded or not", async () => {
    for (const it of [event(delivery.body, false), event(Buffer.from(delivery.body).toString("base64"), true)]) {
      const result = await make()(it);
      expect(result.statusCode).toBe(200);
      expect(result.headers["x-net-serverless"]).toBe("1");
      expect(JSON.parse(result.body)).toMatchObject({ outcome: "ok" });
    }
  });

  it("answers a visitor without running anything", async () => {
    const result = await make()({ requestContext: { http: { method: "GET" } } });
    expect(JSON.parse(result.body)).toMatchObject({ outcome: "refused", code: "not_found" });
  });
});
