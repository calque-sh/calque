/**
 * The refusals the direct-columnar engine raises, and the codes the client
 * classifies them by.
 */
type RuntimeErrorCode =
  /** Bytes that are not the artifact the plan bound, or are not intact. */
  | "ARTIFACT_INVALID"
  /** A change frame that does not continue this mount's canonical stream. */
  | "CHANGE_STREAM_INVALID"
  /** The reservation would exceed the mount's admitted memory. */
  | "CAPACITY_EXCEEDED"
  /** A request that this mount's current lifecycle state does not allow. */
  | "INVALID_LIFECYCLE"
  /** A malformed request: a caller error, not a state one. */
  | "INVALID_REQUEST"
  /**
   * A transport hiccup the live session retries, including a server that asked
   * to be tried again.
   */
  | "CANCELLED"
  /**
   * The change endpoint's address answered a request with a refusal that is
   * not calque's, as a proxy without a route does. The live session retries a
   * few.
   */
  | "CHANGE_REQUEST_REFUSED"
  /** The mount fell behind the source's durable range and must rebuild. */
  | "RESNAPSHOT_REQUIRED"
  /**
   * The change stream refused the plan's authorization: its grant expired,
   * or its generation was fenced and this mount asked past the barrier. The
   * session rebuilds from a fresh grant, or locks.
   */
  | "AUTHORIZATION_EXPIRED"
  /**
   * An authenticated revocation barrier stood in the batch. Nothing from that
   * batch is applied: the mount holds state the barrier retires, so it must
   * suspend and rebuild rather than advance.
   */
  | "AUTHORIZATION_REVOKED"
  /** The browser could not load a script a worker needs, so it did nothing. */
  | "WORKER_NOT_LOADED";

export class RuntimeError extends Error {
  readonly code: RuntimeErrorCode;

  constructor(code: RuntimeErrorCode, message: string) {
    super(message);
    this.name = "RuntimeError";
    this.code = code;
  }
}

/**
 * Why `worker` fired `event`, its `error` event. An exception its script threw
 * carries a message; a script the browser could not load, as when the network
 * cut its request, fires a bare event.
 */
export function workerFailure(event: Event, worker: string): Error {
  const { message } = event as Partial<ErrorEvent>;
  return message
    ? new Error(message)
    : new RuntimeError("WORKER_NOT_LOADED", `${worker} did not load`);
}
