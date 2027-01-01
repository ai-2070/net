// SPDX-License-Identifier: MIT OR Apache-2.0
import { readFileSync } from "node:fs";

export interface Message {
  name: string;
  now: number;
  headers: Record<string, string>;
  body: string;
  /** Of a good message. */
  transcript?: string;
  /** What a bad one is refused for. */
  code?: string;
}

export interface Fixture {
  forward_seed: string;
  forward_key: string;
  workload_seed: string;
  workload_key: string;
  deployment: string;
  token: { text: string; id: string };
  request: Message & { method: string; path: string };
  delivery: Message;
  replies: { name: string; nonce: string; status: number; body: string; signature: string; transcript: string }[];
  refused_deliveries: Message[];
}

// Written by `adapters/serverless/tests/contract_fixture.rs`.
const file = new URL("../../adapters/serverless/tests/fixtures/contract_v1.json", import.meta.url);
export const fixture = JSON.parse(readFileSync(file, "utf8")) as Fixture;

export const bytes = (text: string) => new TextEncoder().encode(text);
export const ORG = "ab".repeat(32);
