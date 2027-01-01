// SPDX-License-Identifier: MIT OR Apache-2.0
// What is signed, and with WebCrypto, which every supported runtime has.

import { fromHex, toHex } from "./contract.js";

type Bytes = Uint8Array<ArrayBuffer>;
type Key = Awaited<ReturnType<typeof crypto.subtle.importKey>>;

const text = new TextEncoder();
// What PKCS #8 puts before an Ed25519 seed.
const PKCS8 = [0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04, 0x20];

function transcript(domain: string, fields: Bytes[]): Bytes {
  const head = text.encode(domain);
  const out = new Uint8Array(fields.reduce((sum, field) => sum + 4 + field.length, head.length));
  const view = new DataView(out.buffer);
  out.set(head);
  let at = head.length;
  for (const field of fields) {
    view.setUint32(at, field.length, true);
    out.set(field, at + 4);
    at += 4 + field.length;
  }
  return out;
}

function number(value: number): Bytes {
  const out = new Uint8Array(8);
  new DataView(out.buffer).setBigUint64(0, BigInt(value), true);
  return out;
}

async function digest(body: Bytes): Promise<Bytes> {
  return new Uint8Array(await crypto.subtle.digest("SHA-256", body));
}

export async function requestTranscript(r: {
  forward: Bytes;
  deployment: string;
  method: string;
  path: string;
  timestamp: number;
  nonce: Bytes;
  body: Bytes;
}): Promise<Bytes> {
  const fields = [r.forward, text.encode(r.deployment), text.encode(r.method), text.encode(r.path)];
  return transcript("net-serverless-request-v1", [...fields, number(r.timestamp), r.nonce, await digest(r.body)]);
}

export async function replyTranscript(forward: Bytes, nonce: Bytes, httpStatus: number, body: Bytes): Promise<Bytes> {
  return transcript("net-serverless-reply-v1", [forward, nonce, number(httpStatus), await digest(body)]);
}

export async function deliveryTranscript(
  forward: Bytes,
  deployment: string,
  timestamp: number,
  nonce: Bytes,
  body: Bytes,
): Promise<Bytes> {
  const fields = [forward, text.encode(deployment), number(timestamp), nonce, await digest(body)];
  return transcript("net-serverless-delivery-v1", fields);
}

/** A workload key from its seed, 64 hex digits. */
export async function signingKey(seed: string): Promise<Key> {
  const bytes = fromHex(seed, 32);
  if (bytes === undefined) throw new TypeError("a workload key is 64 lower-case hex digits");
  return crypto.subtle.importKey("pkcs8", new Uint8Array([...PKCS8, ...bytes]), "Ed25519", false, ["sign"]);
}

export async function sign(key: Key, message: Bytes): Promise<string> {
  return toHex(new Uint8Array(await crypto.subtle.sign("Ed25519", key, message)));
}

export async function verifyingKey(key: Bytes): Promise<Key> {
  return crypto.subtle.importKey("raw", key, "Ed25519", false, ["verify"]);
}

export async function verify(key: Key, message: Bytes, signature: string | null): Promise<boolean> {
  const bytes = fromHex(signature ?? "", 64);
  return bytes !== undefined && crypto.subtle.verify("Ed25519", key, bytes, message);
}

export function newNonce(): Bytes {
  return crypto.getRandomValues(new Uint8Array(16));
}
