/**
 * Cross-border actions (browser plan §9 item 4): region A asks region B to
 * act on an entity B owns — a hit across the border, a door on the other
 * side — and **B's authority decides**. At-most-once, like handoff:
 *
 * - A sends `{ id, name, input }` and repeats it until B answers.
 * - B runs the action ONCE per id, records the outcome in `acts` in the same
 *   commit as its effect, makes both durable, and answers. Every repeat of
 *   that id gets the recorded answer and changes nothing.
 * - A that hears nothing within `giveUpMs` reports `unresolved`: the action
 *   may or may not have happened, but it never happened twice. The caller
 *   decides whether to ask again under a NEW id.
 *
 * A's pending actions are not persisted: an action A loses in a crash either
 * reached B (and happened once) or did not (and did not happen).
 *
 * B must remember an id for as long as A may repeat it. A's horizon rides
 * with the request (`g`, A's `giveUpMs`), and B keeps that record for at
 * least `g` plus its own retention. Before, B pruned by its own timing
 * alone, so a host with a short `actionTiming` forgot an id a
 * long-retrying neighbour was still sending, and ran it again
 * (BUG_AUDIT_2026_11_14 WORLD-05).
 */

import type { RegionState } from './handoff.js';

/** A to B: act on something B owns. */
export interface ForwardedAction {
  readonly k: 'act';
  readonly id: string;
  /** The asking region. */
  readonly from: string;
  readonly name: string;
  readonly input: unknown;
  /**
   * How long, ms, the asking region keeps repeating this request (its
   * `giveUpMs`). Absent from senders before it.
   */
  readonly g?: number;
}

/** The longest sender horizon a target honours, ms: a record is never kept longer than this plus its own retention. */
export const MAX_ACTION_HORIZON_MS = 3_600_000;

/** B to A: the recorded outcome of one action id, the same every time. */
export type ActionResult =
  | { readonly k: 'result'; readonly id: string; readonly from: string; readonly ok: true; readonly output: unknown }
  | { readonly k: 'result'; readonly id: string; readonly from: string; readonly ok: false; readonly reason: string };

/** An outcome the target recorded for an action id. */
export interface ActRecord {
  readonly at: number;
  /**
   * Keep the record at least this long after `at`, ms: the sender's horizon
   * plus the target's retention, when the sender stated one.
   */
  readonly keep?: number;
  readonly ok: boolean;
  readonly output?: unknown;
  readonly reason?: string;
}

/**
 * How a region applies one kind of forwarded action: the entities after it
 * and the answer, or a refusal reason (string). Pure: the driver commits the
 * returned entities, the record and nothing else.
 */
export type BorderAction<E> = (
  entities: Readonly<Record<string, E>>,
  input: unknown,
  from: string,
) => { readonly entities: Readonly<Record<string, E>>; readonly output: unknown } | string;

const has = (record: object, key: string): boolean => Object.prototype.hasOwnProperty.call(record, key);

function resultOf(region: string, id: string, record: ActRecord): ActionResult {
  return record.ok
    ? { k: 'result', id, from: region, ok: true, output: record.output ?? null }
    : { k: 'result', id, from: region, ok: false, reason: record.reason ?? 'refused' };
}

/**
 * At the target: apply a forwarded action once per id and answer every copy
 * of it the same way. An unknown action name is refused (and recorded, so
 * the answer stays the same).
 */
export function onForwardedAction<E>(
  state: RegionState<E>,
  act: ForwardedAction,
  now: number,
  actions: Readonly<Record<string, BorderAction<E>>>,
  retentionMs?: number,
): { readonly state: RegionState<E>; readonly reply: ActionResult } {
  const acts = state.acts ?? {};
  if (has(acts, act.id)) return { state, reply: resultOf(state.region, act.id, acts[act.id]!) };
  let record: ActRecord;
  let entities = state.entities;
  const handler = has(actions, act.name) ? actions[act.name] : undefined;
  if (handler === undefined) {
    record = { at: now, ok: false, reason: `no action '${act.name}' here` };
  } else {
    let outcome: ReturnType<BorderAction<E>>;
    try {
      outcome = handler(state.entities, act.input, act.from);
    } catch (error) {
      outcome = `action threw: ${String(error)}`;
    }
    if (typeof outcome === 'string') {
      record = { at: now, ok: false, reason: outcome };
    } else {
      entities = outcome.entities;
      record = { at: now, ok: true, output: outcome.output };
    }
  }
  const horizon = act.g === undefined ? undefined : Math.min(Math.max(0, act.g), MAX_ACTION_HORIZON_MS);
  if (horizon !== undefined && retentionMs !== undefined) record = { ...record, keep: horizon + retentionMs };
  const nextActs: Record<string, ActRecord> = { ...acts };
  Object.defineProperty(nextActs, act.id, { value: record, enumerable: true, writable: true, configurable: true });
  return { state: { ...state, entities, acts: nextActs }, reply: resultOf(state.region, act.id, record) };
}

/**
 * Region A to neighbour B: A's entities near their shared border, read-only
 * (plan §9 item 5, ghosting). Newer `seq` replaces older; nothing here is
 * authoritative in B.
 */
export interface GhostFrame<E> {
  readonly k: 'ghost';
  readonly from: string;
  readonly seq: number;
  readonly entities: Readonly<Record<string, E>>;
  /**
   * The sender's ghosting cadence, ms: its `everyMs` rounded up to whole
   * ticks, as frames really go out. The receiver holds the frame for five of
   * the SENDER's rounds, not its own (WORLD-08), and never for less than
   * five of its own ticks. Absent from an older sender, which the receiver
   * judges by its own cadence.
   */
  readonly e?: number;
}

/**
 * Which neighbours of region `r:<rx>:<rz>` (squares of `size`) should see an
 * entity at (x, z) within `margin` of their edge — up to three (two sides
 * and the corner between them).
 */
export function ghostTargets(region: string, x: number, z: number, size: number, margin: number): string[] {
  const match = /^r:(-?\d+):(-?\d+)$/.exec(region);
  if (match === null) return [];
  const rx = Number(match[1]);
  const rz = Number(match[2]);
  const near = (low: number, high: number, at: number): number[] => {
    const out: number[] = [0];
    if (at - low < margin) out.push(-1);
    if (high - at <= margin) out.push(1);
    return out;
  };
  const out: string[] = [];
  for (const dx of near(rx * size, (rx + 1) * size, x)) {
    for (const dz of near(rz * size, (rz + 1) * size, z)) {
      if (dx !== 0 || dz !== 0) out.push(`r:${rx + dx}:${rz + dz}`);
    }
  }
  return out;
}

/**
 * Forget action records older than `retentionMs`, and older than the
 * record's own `keep` (its sender's horizon plus retention) when it has one.
 */
export function pruneActs<E>(state: RegionState<E>, now: number, retentionMs: number): RegionState<E> {
  const acts = state.acts;
  if (acts === undefined) return state;
  let next: Record<string, ActRecord> | null = null;
  for (const [id, record] of Object.entries(acts)) {
    if (now - record.at > Math.max(retentionMs, record.keep ?? 0)) {
      next ??= { ...acts };
      delete next[id];
    }
  }
  return next === null ? state : { ...state, acts: next };
}
