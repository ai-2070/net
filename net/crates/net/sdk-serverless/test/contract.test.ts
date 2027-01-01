// SPDX-License-Identifier: MIT OR Apache-2.0
import { createHash } from "node:crypto";
import { readdirSync, readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";
import * as c from "../src/contract.js";
import * as s from "../src/signing.js";
import { bytes, fixture } from "./fixture.js";

const hex = (text: string) => c.fromHex(text, text.length / 2)!;

describe("the same bytes as the forward", () => {
  it("signs a request", async () => {
    const { request: r } = fixture;
    const message = await s.requestTranscript({
      forward: hex(fixture.forward_key),
      deployment: fixture.deployment,
      method: r.method,
      path: r.path,
      timestamp: Number(r.headers["x-net-timestamp"]),
      nonce: hex(r.headers["x-net-nonce"]!),
      body: bytes(r.body),
    });
    expect(c.toHex(message)).toBe(r.transcript);
    expect(await s.sign(await s.signingKey(fixture.workload_seed), message)).toBe(r.headers["x-net-signature"]);
  });

  it("checks a delivery and every reply", async () => {
    const key = await s.verifyingKey(hex(fixture.forward_key));
    const { delivery: d } = fixture;
    const nonce = hex(d.headers["x-net-nonce"]!);
    const message = await s.deliveryTranscript(hex(fixture.forward_key), fixture.deployment, d.now, nonce, bytes(d.body));
    expect(c.toHex(message)).toBe(d.transcript);
    expect(await s.verify(key, message, d.headers["x-net-signature"]!)).toBe(true);
    for (const r of fixture.replies) {
      const signed = await s.replyTranscript(hex(fixture.forward_key), hex(r.nonce), r.status, bytes(r.body));
      expect(c.toHex(signed), r.name).toBe(r.transcript);
      expect(await s.verify(key, signed, r.signature), r.name).toBe(true);
      expect(await s.verify(key, signed, r.signature.toUpperCase()), r.name).toBe(false);
    }
  });

  it("names a token by its hash", () => {
    expect(createHash("sha256").update(fixture.token.text).digest("hex")).toBe(fixture.token.id);
  });
});

describe("base64", () => {
  it("survives the round trip at every length, and past the argument limit", () => {
    for (const length of [0, 1, 2, 3, 4, 255, 0x6000, 0x6001, 300_000]) {
      const data = Uint8Array.from({ length }, (_, i) => (i * 31) & 255);
      const text = c.toBase64(data);
      expect(text).toBe(Buffer.from(data).toString("base64"));
      expect(c.fromBase64(text, length)).toEqual(data);
      if (length > 0) expect(c.fromBase64(text, length - 1)).toBe("too_large");
    }
  });

  it("has one way to write each value", () => {
    for (const bad of ["aGk", "aG k", "aGl=", "a===", "====", "aGk=aGk=", "aG_-", "aGk=\n"]) {
      expect(c.fromBase64(bad, 100), bad).toBe("malformed");
    }
  });
});

describe("the package", () => {
  const root = new URL("../", import.meta.url);

  it("has no dependency and carries no native code", () => {
    const manifest = JSON.parse(readFileSync(new URL("package.json", root), "utf8")) as Record<string, unknown>;
    for (const kind of ["dependencies", "peerDependencies", "optionalDependencies"]) expect(manifest[kind], kind).toBeUndefined();
  });

  it("imports only its own files, and Node only in the Lambda entry", () => {
    const files = readdirSync(new URL("src/", root));
    expect(files.length).toBeGreaterThan(4);
    for (const file of files) {
      const text = readFileSync(new URL(`src/${file}`, root), "utf8");
      const from = [...text.matchAll(/(?:from|import\()\s*"([^"]+)"/g)].map((m) => m[1]!);
      for (const name of from) expect(name, file).toMatch(/^\.\/[a-z]+\.js$/);
      // `Buffer` is Node's, too.
      if (file !== "lambda.ts") expect(text, file).not.toMatch(/\bBuffer\b|\bprocess\./);
    }
  });
});
