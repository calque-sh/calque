import { SyncError } from "../error.js";
import {
  ArtifactPreparingError,
  AuthUnavailableError,
  MAX_PREPARING_WAIT_MS,
  UnavailableError,
} from "../transport.js";

/**
 * Delays before a bootstrap or an artifact download is asked for again. Every
 * retry resends the grant the first attempt took, so the 9.75 s total stays
 * well inside a short-lived grant's lifetime.
 */
const RETRY_DELAYS_MS: readonly number[] = [
  250, 500, 1_000, 2_000, 3_000, 3_000,
];

/**
 * Whether `error` passes by itself: the network cut the request, the server,
 * or a proxy in front of it, answered that it is away for now, or `auth()`
 * gave nothing.
 */
export function transient(error: unknown): error is SyncError {
  return (
    error instanceof UnavailableError ||
    error instanceof AuthUnavailableError ||
    (error instanceof SyncError &&
      error.code === "NETWORK_ERROR" &&
      error.scope === "sync")
  );
}

/** Whether a load that failed with `error` is worth repeating, unchanged. */
export function passes(error: SyncError): boolean {
  return error instanceof ArtifactPreparingError || transient(error);
}

/**
 * How long to wait before asking again after the `attempt`th failure, counted
 * from zero, of a request that first failed at `since`: the schedule's delay
 * or the answer's `Retry-After`, whichever is longer. Undefined for an error
 * that does not pass by itself, once the schedule is spent, and for a wait
 * that would end past `MAX_PREPARING_WAIT_MS`.
 */
export function retryDelayMs(
  error: unknown,
  attempt: number,
  since: number,
): number | undefined {
  const scheduled = RETRY_DELAYS_MS[attempt];
  if (scheduled === undefined || !transient(error)) return undefined;
  const delayMs =
    error instanceof UnavailableError
      ? Math.max(scheduled, error.retryAfterMs)
      : scheduled;
  return Date.now() - since + delayMs > MAX_PREPARING_WAIT_MS
    ? undefined
    : delayMs;
}

/**
 * How long a session that reported `error` waits before it loads again. The
 * spread keeps the pages of one outage from asking together.
 */
export function laterMs(error: SyncError): number {
  return Math.max(
    4_000 + Math.random() * 2_000,
    error instanceof UnavailableError || error instanceof ArtifactPreparingError
      ? error.retryAfterMs
      : 0,
  );
}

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
