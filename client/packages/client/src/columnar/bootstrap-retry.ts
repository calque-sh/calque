import type { SyncError } from "../error.js";

/**
 * Delays between bootstrap requests whose `fetch` rejected, as while the
 * service starts or a proxy is between upstreams, or that the server answered
 * `503 INTERNAL_RETRYABLE`, as while it re-establishes its replication
 * session. A response with any other status, 5xx included, is reported
 * without a second request. Every retry resends the
 * grant the first attempt took, so the 9.75 s total stays well inside a
 * short-lived grant's lifetime. The artifact download uses the same schedule
 * for a request or body the network cut.
 */
export const BOOTSTRAP_RETRY_DELAYS_MS: readonly number[] = Object.freeze([
  250, 500, 1_000, 2_000, 3_000, 3_000,
]);

/**
 * A load that starts over, once: a fresh plan can replace an expired
 * capability or shorten an overlong catch-up, and fresh workers one whose
 * script did not load. Only the catch-up needs a different snapshot cursor.
 */
export class Replan {
  readonly error: SyncError;
  readonly exhaustedCut: string | undefined;

  constructor(error: SyncError, exhaustedCut?: string) {
    this.error = error;
    this.exhaustedCut = exhaustedCut;
  }
}
