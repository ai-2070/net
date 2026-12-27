/**
 * Exclusive island claims: hold an island that no other node holds, for work
 * that must not run twice. See {@link MeshNode.claimIslandExclusive}.
 */

import type { ExclusiveIsland as NapiExclusiveIsland } from '@net-mesh/core';

/**
 * Why an exclusive claim ended:
 *
 * - `no_majority`: no majority of the voters answered for 20 seconds, or this
 *   process did not run for that long.
 * - `refused`: a majority of the voters no longer hold the island for this node.
 * - `shutdown`: the node was shut down.
 * - `released`: {@link ExclusiveIsland.release} was called.
 */
export type ClaimLossReason = 'no_majority' | 'refused' | 'shutdown' | 'released';

const REASONS: Record<ClaimLossReason, string> = {
  no_majority: 'no majority of its voters answered in time',
  refused: 'a majority of its voters refused to renew it',
  shutdown: 'the node was shut down',
  released: 'it was released',
};

/**
 * An exclusive claim was lost. Whatever runs on the island has to stop now:
 * another node may get it 10 seconds later.
 */
export class ClaimLostError extends Error {
  constructor(
    readonly island: bigint,
    readonly reason: ClaimLossReason,
  ) {
    super(`exclusive claim of island 0x${island.toString(16)} lost: ${REASONS[reason]}`);
    this.name = 'ClaimLostError';
    Object.setPrototypeOf(this, ClaimLostError.prototype);
  }
}

/**
 * Too few of an island's voters answered to say whether it is taken. A voter
 * that has just started answers nobody for 30 seconds.
 */
export class TooFewVotersError extends Error {
  constructor(detail: string) {
    super(detail);
    this.name = 'TooFewVotersError';
    Object.setPrototypeOf(this, TooFewVotersError.prototype);
  }
}

const TOO_FEW_VOTERS = 'island:too_few_voters: ';
const CLAIM_LOST = /^island:claim_lost:(\w+):/;

/** @internal */
export function toClaimError(e: unknown): unknown {
  const message = (e as Error | undefined)?.message ?? '';
  return message.startsWith(TOO_FEW_VOTERS)
    ? new TooFewVotersError(message.slice(TOO_FEW_VOTERS.length))
    : e;
}

/**
 * Claims that were not released. The registry holds the native claim, so the
 * island stays held until the callback below has run.
 */
const forgotten = new FinalizationRegistry<NapiExclusiveIsland>((native) => {
  process.emitWarning(
    `an exclusive claim of island 0x${native.island.toString(16)} was garbage collected without release()`,
    'NetClaimWarning',
  );
  native.release().catch(() => {});
});

/**
 * An island that this node holds and no other node does, until it is released
 * or lost. It renews itself.
 *
 * Do the work with {@link run}, or under {@link signal}. JavaScript cannot stop
 * a job from outside, so the job has to honour the signal: hand it to `fetch`,
 * to a child process, to timers, and ask {@link check} after work that blocked
 * the event loop. A loss is told at the latest 20 seconds after the node was cut
 * off, and at least 10 seconds before another node can have the island.
 *
 * What the claim cannot do is take back what this node has already sent. A
 * process that was paused may have a request on its way that arrives after the
 * next holder has started. Hand {@link fencingToken} to the resource with every
 * request, and let it refuse a token lower than the highest it has seen.
 *
 * Release it when the work is done, also with `await using`. A claim that is
 * garbage collected without that is released too, with a process warning: do
 * not rely on it, as it can take arbitrarily long.
 */
export class ExclusiveIsland {
  /** The island held. */
  readonly island: bigint;
  /**
   * A number that is higher for every later holder of the island, on whatever
   * node, and stays the same for this claim. Above 2^53, so keep it a `bigint`:
   * `Number` and `JSON.stringify` do not carry it.
   *
   * A voter that restarts forgets the numbers it has seen; then the wall clocks
   * of the claimants order them, which have to agree within 20 seconds.
   */
  readonly fencingToken: bigint;
  /**
   * Aborted when the claim is lost or released, with a {@link ClaimLostError}
   * as its reason.
   */
  readonly signal: AbortSignal;
  readonly #native: NapiExclusiveIsland;
  #released: Promise<void> | undefined;

  /** @internal */
  constructor(native: NapiExclusiveIsland) {
    this.#native = native;
    const island = native.island;
    this.island = island;
    this.fencingToken = native.fencingToken;
    // Nothing here may refer to `this`: the native side keeps the callback.
    const controller = new AbortController();
    this.signal = controller.signal;
    native.onLost((reason) =>
      controller.abort(new ClaimLostError(island, reason as ClaimLossReason)),
    );
    forgotten.register(this, native, this);
  }

  /**
   * Throws a {@link ClaimLostError} unless the island is held right now. It
   * asks the clock, so unlike {@link signal} it is right also while the event
   * loop is blocked, or just after the process was paused.
   */
  check(): void {
    try {
      this.#native.check();
    } catch (e) {
      throw this.#lost(e);
    }
  }

  #lost(e: unknown): unknown {
    const reason = CLAIM_LOST.exec((e as Error | undefined)?.message ?? '')?.[1];
    return reason ? new ClaimLostError(this.island, reason as ClaimLossReason) : e;
  }

  /**
   * Run `job` while the island is held.
   *
   * Resolves to what `job` returns if the island was held until then. If the
   * claim is lost, `signal` is aborted and this rejects with a
   * {@link ClaimLostError} at once, without waiting for the job: it is still
   * running if it does not honour the signal.
   *
   * The claim is still held afterwards: run the next job, or release it.
   */
  async run<T>(job: (signal: AbortSignal) => T | PromiseLike<T>): Promise<T> {
    this.check();
    const { signal } = this;
    let onAbort!: () => void;
    const lost = new Promise<never>((_, reject) => {
      onAbort = () => reject(signal.reason);
      signal.addEventListener('abort', onAbort, { once: true });
    });
    try {
      const result = await Promise.race([lost, (async () => job(signal))()]);
      this.check();
      return result;
    } finally {
      signal.removeEventListener('abort', onAbort);
    }
  }

  /**
   * Give the island back, so that another node can have it at once. Rejects
   * with a {@link ClaimLostError} if the claim had been lost before: the work
   * may then have overlapped with another node's. Further calls return what the
   * first one did.
   */
  release(): Promise<void> {
    forgotten.unregister(this);
    this.#released ??= this.#native.release().catch((e: unknown) => {
      throw this.#lost(e);
    });
    return this.#released;
  }

  /** {@link release}, for `await using`. */
  async [Symbol.asyncDispose](): Promise<void> {
    await this.release();
  }
}
