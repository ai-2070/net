// SPDX-License-Identifier: MIT OR Apache-2.0
// Contract v1: the names, bounds and encodings that the forward and this package share. The Rust side is
// `adapters/serverless/src/contract.rs`; `contract_v1.json` holds both to the same bytes.

export const CONTRACT = 1;
export const UNARY = "unary";

export const DEFAULT_PAYLOAD_BYTES = 1024 * 1024;
export const MAX_PAYLOAD_BYTES = 4 * 1024 * 1024;
export const ENVELOPE_BYTES = 16 * 1024;
export const DEFAULT_DEADLINE_MS = 30_000;
export const MAX_DEADLINE_MS = 300_000;
export const MAX_AGE_MS = 30_000;
export const MAX_AHEAD_MS = 5_000;
export const MAX_REMEMBERED_NONCES = 16_384;

export const H_FORWARD = "x-net-forward";
export const H_NONCE = "x-net-nonce";
export const H_DEPLOYMENT = "x-net-deployment";
export const H_TIMESTAMP = "x-net-timestamp";
export const H_SIGNATURE = "x-net-signature";
export const H_WRAPPER = "x-net-serverless";

/** What a handler that fails without saying how is reported as. */
export const HANDLER_FAILED = 0x8001;

const CODES = [
  "malformed",
  "unsupported_contract",
  "unsupported_call_shape",
  "too_large",
  "unauthenticated",
  "wrong_forward",
  "stale_request",
  "replayed",
  "restarting",
  "scope",
  "quota",
  "busy",
  "no_provider",
  "provider_not_connected",
  "credentials",
  "platform_rejected",
  "deadline_too_short",
  "stale_generation",
  "host_not_allowed",
  "too_many",
  "not_found",
] as const;

/** Why nothing was dispatched. */
export type Code = (typeof CODES)[number];

export function isCode(value: unknown): value is Code {
  return (CODES as readonly unknown[]).includes(value);
}

export type Verb = "call" | "query" | "offer" | "delegate";
export type Access = "same_org" | "granted" | "same_org_or_granted";

/** One capability by its whole name, or all whose names start the same. */
export type CapabilityTarget = { exact: string } | { prefix: string };

/** What a credential allows. */
export interface Scope {
  verbs: Verb[];
  targets: { organization: string; capability: CapabilityTarget }[];
  /** Where an endpoint may be. Only together with `offer`. */
  hosts?: string[];
  /** Unix milliseconds. */
  expires_at: number;
  calls_per_minute: number;
  max_active: number;
}

/** Who called, as the provider's admission verified it. */
export interface Caller {
  entity: string;
  acting_org: string;
  provider_org: string;
  provider: string;
}

export interface Delivery {
  contract: number;
  call_shape: string;
  deployment: string;
  capability: string;
  generation: number;
  call_id: string;
  deadline_at: number;
  caller: Caller;
  payload_b64: string;
}

export function bodyBytes(payloadBytes: number): number {
  return Math.ceil(payloadBytes / 3) * 4 + ENVELOPE_BYTES;
}

export function isFresh(timestamp: number, now: number): boolean {
  return timestamp <= now + MAX_AHEAD_MS && now <= timestamp + MAX_AGE_MS;
}

export function isCapability(name: string): boolean {
  return name.length <= 128 && /^[a-z0-9](?:[a-z0-9._-]*[a-z0-9])?$/.test(name);
}

export function isLabel(name: string): boolean {
  return name.length <= 63 && /^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$/.test(name);
}

export function isKey(text: unknown): text is string {
  return typeof text === "string" && /^[0-9a-f]{64}$/.test(text);
}

/** Read `length` bytes of lower-case hex digits, or nothing. */
export function fromHex(text: string, length: number): Uint8Array<ArrayBuffer> | undefined {
  if (text.length !== 2 * length || !/^[0-9a-f]*$/.test(text)) return undefined;
  const out = new Uint8Array(length);
  for (let i = 0; i < length; i++) out[i] = Number.parseInt(text.slice(2 * i, 2 * i + 2), 16);
  return out;
}

export function toHex(bytes: Uint8Array): string {
  let out = "";
  for (const byte of bytes) out += byte.toString(16).padStart(2, "0");
  return out;
}

export function toBase64(bytes: Uint8Array): string {
  const parts: string[] = [];
  // `fromCharCode` takes its input as arguments, of which there can only be so many.
  for (let i = 0; i < bytes.length; i += 0x6000) {
    parts.push(btoa(String.fromCharCode(...bytes.subarray(i, i + 0x6000))));
  }
  return parts.join("");
}

/** Read padded base64 that decodes to at most `limit` bytes. Like the forward, it takes one way to write each value. */
export function fromBase64(text: string, limit: number): Uint8Array<ArrayBuffer> | "malformed" | "too_large" {
  if (text.length > Math.ceil(limit / 3) * 4) return "too_large";
  if (text.length % 4 !== 0 || !/^[A-Za-z0-9+/]*={0,2}$/.test(text)) return "malformed";
  const binary = atob(text);
  if (text.endsWith("=") && btoa(binary.slice(binary.length - (binary.length % 3))) !== text.slice(-4)) return "malformed";
  if (binary.length > limit) return "too_large";
  const out = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) out[i] = binary.charCodeAt(i);
  return out;
}

/** The object in `text`, if it is one and has these fields and no others. */
export function readObject(text: string, fields: readonly string[]): Record<string, unknown> | undefined {
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    return undefined;
  }
  return hasFields(value, fields) ? value : undefined;
}

export function hasFields(value: unknown, fields: readonly string[]): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const keys = Object.keys(value);
  return keys.length === fields.length && fields.every((field) => Object.hasOwn(value, field));
}

/** A stream's bytes as text, or nothing once there are more than `limit`. */
export async function readBounded(body: ReadableStream<Uint8Array> | null, limit: number): Promise<Uint8Array<ArrayBuffer> | undefined> {
  if (body === null) return new Uint8Array(0);
  const parts: Uint8Array[] = [];
  let length = 0;
  const reader = body.getReader();
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    length += value.length;
    if (length > limit) {
      await reader.cancel().catch(() => {});
      return undefined;
    }
    parts.push(value);
  }
  const out = new Uint8Array(length);
  let at = 0;
  for (const part of parts) {
    out.set(part, at);
    at += part.length;
  }
  return out;
}
