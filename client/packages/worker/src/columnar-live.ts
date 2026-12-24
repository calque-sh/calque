/**
 * Live change delivery for a direct-columnar mount.
 *
 * One request loop against the authorized change endpoint, feeding whole
 * batches to a mount that applies them whole. Each request asks from the
 * cursor the mount reported after its last publication, so a refused batch
 * cannot advance the request and an accepted one cannot be asked for twice.
 *
 * A request asks for one open response that the server keeps writing batches
 * to. Batches that arrive while the mount applies a group are held and applied
 * together as one publication.
 *
 * A mount opened from a bootstrap plan may start behind the plan's activation
 * cursor, and the endpoint serves that stretch only to a fenced request. Given
 * an `activationFence`, the session catches up to the fence first and polls
 * live once the mount stands on it.
 *
 * A renewed plan replaces the plan id and scope token from the next request
 * on. The request in flight keeps the terms it was sent with, which the server
 * honours until they expire, and its batches are checked against them.
 */
import { create, toBinary } from "@bufbuild/protobuf";
import { equalBytes } from "@calque/core";
import {
  ChangeBatchSplitter,
  FrameDecoder,
  FrameError,
  change,
} from "@calque/protocol";

import {
  awaitedLater,
  BoundedQueue,
  delay,
  stopReading,
  unlessSilent,
} from "./async.js";
import type {
  AppliedChangeBatch,
  ApplyChangeOptions,
  ColumnarChangeFence,
} from "./columnar-worker-client.js";
import { RuntimeError } from "./runtime-error.js";

const CHANGE_MEDIA_TYPE = "application/vnd.calque.change.v1+protobuf";
const REGISTERS_WRITES_HEADER = "x-calque-registers-writes";
const RETRY_INITIAL_MS = 100;
const RETRY_MAX_MS = 5_000;
/** The retries of refusals that are not calque's, which take 31 s. */
const MAX_REFUSED_RETRIES = 11;
/**
 * The most transactions a request asks for in one batch. A batch applies only
 * once all of it has arrived, so this bounds the work left after a live
 * batch's last byte. A folded catch-up batch carries one transaction, bounded
 * by the batch's bytes.
 */
const MAX_BATCH_TRANSACTIONS = 250;
/** The most batches spent reaching the activation fence from one cut. */
const MAX_CATCH_UP_BATCHES = 16_384;
/** The longest `long_poll_timeout_ms` the change endpoint accepts. */
const MAX_LONG_POLL_TIMEOUT_MS = 120_000;
/**
 * How long past the wait a request asked for the server may stay silent. The
 * server ends every response by that wait, and builds a batch in between, so
 * more silence is a frozen server or a dead path, and is asked past.
 */
const SILENCE_MARGIN_MS = 10_000;
const MAX_ERROR_BODY_BYTES = 64 * 1024;

const encoder = new TextEncoder();

/** A newer cut can shorten this catch-up. Other capacity failures cannot. */
export class CatchUpLimitError extends RuntimeError {
  constructor() {
    super(
      "CAPACITY_EXCEEDED",
      `the fenced catch-up did not reach the activation cursor within ${MAX_CATCH_UP_BATCHES} batches`,
    );
  }
}

/**
 * What one applied batch tells the session. The session forwards
 * `latestCommitTimeUnixMicros` without reading it, so a mount may omit it.
 */
export type ColumnarLivePublication = Omit<
  AppliedChangeBatch,
  "latestCommitTimeUnixMicros"
> &
  Partial<Pick<AppliedChangeBatch, "latestCommitTimeUnixMicros">>;

/** The mount surface the session needs. `EngineWorkerClient` satisfies it. */
export interface ColumnarLiveMount {
  /** Applies the batches as one publication, every batch or none. */
  applyChangeBatches(
    batches: readonly Uint8Array[],
    options?: ApplyChangeOptions,
  ): Promise<ColumnarLivePublication>;
}

/** The plan a request names, and the token that authorizes it. */
export interface ColumnarLiveTerms {
  readonly planId: string;
  readonly authorizationScopeToken: string;
}

export interface ColumnarLiveSessionOptions extends ColumnarLiveTerms {
  readonly endpoint: string;
  readonly tableIds: readonly string[];
  readonly clientInstanceId: string;
  readonly deviceId: string;
  /** The mount's cursor at open, from the `open` response's state. */
  readonly cursor: Uint8Array;
  readonly maxBatchBytes: number;
  readonly longPollTimeoutMs: number;
  /**
   * Whether each poll declares that this mount can consume a
   * `RevocationBarrier` body, which the server sends only to a mount that
   * declares it. Set it only when a barrier verification key is configured: a
   * mount with no key refuses every barrier.
   */
  readonly acceptRevocationBarrier?: boolean;
  /**
   * The plan's activation cursor and per-table starts. When the mount's
   * cursor is behind it, the session catches up with fenced requests before it
   * polls live; when they are equal, the first poll is already live.
   */
  readonly activationFence?: ColumnarChangeFence;
  /**
   * The mutation ids the mount holds as pending, read when each poll is
   * built. The server attributes an echo only to ids the request named, so a
   * mutation submitted while a poll is in flight is carried by the next one;
   * `nudge()` makes that next one start at once.
   */
  readonly pendingMutationIds?: () => readonly string[];
  readonly fetch?: typeof globalThis.fetch;
  /**
   * The catch-up's first request, sent by `sendCatchUp` before the mount
   * opened. The session's first request reads its response when it would
   * have sent exactly that request itself, and abandons it otherwise.
   */
  readonly sent?: SentCatchUp;
  /** Called after each published batch, on the same turn the mount advanced. */
  readonly onPublished?: (applied: ColumnarLivePublication) => void;
  /** Called once when the loop stops for a reason other than `stop()`. */
  readonly onFailed?: (error: unknown) => void;
}

/** What a change request is built from, before any mount exists. */
export type ColumnarLiveRequestOptions = Pick<
  ColumnarLiveSessionOptions,
  | "endpoint"
  | "planId"
  | "authorizationScopeToken"
  | "tableIds"
  | "clientInstanceId"
  | "deviceId"
  | "cursor"
  | "maxBatchBytes"
  | "longPollTimeoutMs"
  | "acceptRevocationBarrier"
  | "activationFence"
  | "fetch"
>;

/** A catch-up request sent ahead of the session that reads its response. */
export interface SentCatchUp {
  readonly body: Uint8Array;
  readonly response: Promise<Response>;
  /** Abandons the request, and the body of its response. */
  abort(): void;
}

/**
 * Sends the fenced catch-up's first request for a mount that will open at
 * `options.cursor`, carrying no pending mutation ids, so that its round trip
 * overlaps the open. Sends nothing when the cursor already stands on the
 * fence, or once `signal` has ended, which also abandons a request it sent.
 */
export function sendCatchUp(
  options: ColumnarLiveRequestOptions,
  signal: AbortSignal,
): SentCatchUp | undefined {
  const fence = options.activationFence;
  if (signal.aborted || !fence || equalBytes(fence.cursor, options.cursor))
    return undefined;
  const controller = new AbortController();
  const abort = (): void => controller.abort();
  signal.addEventListener("abort", abort, { once: true });
  const body = changeRequestBody(options, options.cursor, fence, options, []);
  const response = awaitedLater(
    sendChangeRequest(
      options.fetch ?? globalThis.fetch.bind(globalThis),
      options.endpoint,
      body,
      controller.signal,
    ),
  );
  return { body, response, abort };
}

type ColumnarLivePhase = "catch-up" | "live";

export interface ColumnarLiveStatus {
  readonly running: boolean;
  readonly phase: ColumnarLivePhase;
  readonly cursor: Uint8Array;
  readonly publishedBatches: number;
  readonly publishedTransactions: number;
  readonly publishedOperations: number;
  readonly failure: string | null;
}

export class ColumnarLiveSession {
  readonly #mount: ColumnarLiveMount;
  readonly #options: ColumnarLiveSessionOptions;
  readonly #fetch: typeof globalThis.fetch;
  #controller: AbortController | undefined;
  #completion: Promise<void> = Promise.resolve();
  readonly #live: PromiseWithResolvers<void> = Promise.withResolvers();
  /**
   * Resolves once the mount stands on the activation fence, after the
   * publication that landed it there, or at once for a mount that started
   * there. Rejects when the loop ends first, including through `stop()`.
   */
  readonly live = awaitedLater(this.#live.promise);
  #cursor: Uint8Array;
  /**
   * The fence still ahead of the mount, cleared when a fenced batch lands the
   * mount on it. Kept as state rather than compared, because a mount that went
   * live and moved past the fence is not behind it again.
   */
  #fence: ColumnarChangeFence | undefined;
  /** The terms the next request is sent with. */
  #terms: ColumnarLiveTerms;
  /** Aborts only the request in flight; the loop's own controller stays. */
  #poll: AbortController | undefined;
  #registering: { poll: AbortController; planId: string } | undefined;
  #relied = false;
  /** The request sent ahead, until the first request takes or drops it. */
  #sent: SentCatchUp | undefined;
  /**
   * Set by `nudge()`; a request that fails while it is set restarts at once.
   */
  #nudged = false;
  #retryDelayMs = RETRY_INITIAL_MS;
  #refusedRetries = 0;
  #catchUpBatches = 0;
  #batches = 0;
  #transactions = 0;
  #operations = 0;
  #failure: string | null = null;

  constructor(mount: ColumnarLiveMount, options: ColumnarLiveSessionOptions) {
    this.#mount = mount;
    this.#options = options;
    this.#fetch = options.fetch ?? globalThis.fetch.bind(globalThis);
    this.#cursor = options.cursor.slice();
    this.#terms = {
      planId: options.planId,
      authorizationScopeToken: options.authorizationScopeToken,
    };
    this.#sent = options.sent;
    const fence = options.activationFence;
    if (fence) {
      if (fence.cursor.byteLength === 0)
        throw new RuntimeError(
          "INVALID_LIFECYCLE",
          "the activation fence has no cursor",
        );
      const named = new Set(fence.tableStarts.map((start) => start.tableId));
      if (
        named.size !== fence.tableStarts.length ||
        named.size !== options.tableIds.length ||
        options.tableIds.some((tableId) => !named.has(tableId))
      )
        throw new RuntimeError(
          "INVALID_LIFECYCLE",
          "the activation fence must name exactly the subscribed tables",
        );
    }
    this.#fence =
      fence && !equalBytes(fence.cursor, this.#cursor) ? fence : undefined;
    if (!this.#fence) this.#live.resolve();
  }

  get status(): ColumnarLiveStatus {
    return {
      running: this.#controller !== undefined,
      phase: this.#fence ? "catch-up" : "live",
      cursor: this.#cursor.slice(),
      publishedBatches: this.#batches,
      publishedTransactions: this.#transactions,
      publishedOperations: this.#operations,
      failure: this.#failure,
    };
  }

  start(): void {
    if (this.#controller) return;
    if (this.#failure !== null)
      throw new RuntimeError(
        "INVALID_LIFECYCLE",
        `the live session already failed: ${this.#failure}`,
      );
    const controller = new AbortController();
    this.#controller = controller;
    this.#completion = this.#run(controller);
  }

  stop(): void {
    const controller = this.#controller;
    this.#controller = undefined;
    controller?.abort();
    this.#sent?.abort();
    this.#sent = undefined;
    this.#live.reject(
      new RuntimeError(
        "INVALID_LIFECYCLE",
        "the live session stopped before it reached the activation fence",
      ),
    );
  }

  /** Resolves once the loop has left. */
  async stopped(): Promise<void> {
    this.stop();
    await this.#completion;
  }

  /** Sends every request from the next one on under a renewed plan. */
  renew(terms: ColumnarLiveTerms): void {
    const relied = this.#relied && terms.planId !== this.#terms.planId;
    this.#terms = terms;
    if (relied) this.nudge();
  }

  /**
   * Restarts the request in flight so the next one carries the current
   * pending mutation ids. The batches that had arrived whole are applied
   * first, and the next request starts without a retry delay.
   */
  nudge(): void {
    if (!this.#controller) return;
    this.#nudged = true;
    this.#registering = undefined;
    this.#relied = false;
    this.#poll?.abort();
  }

  nudgeForWrite(): void {
    const registering = this.#registering;
    if (
      registering !== undefined &&
      registering.poll === this.#poll &&
      !registering.poll.signal.aborted &&
      registering.planId === this.#terms.planId
    ) {
      this.#relied = true;
      return;
    }
    this.nudge();
  }

  async #run(controller: AbortController): Promise<void> {
    this.#retryDelayMs = RETRY_INITIAL_MS;
    this.#catchUpBatches = 0;
    while (this.#controller === controller && !controller.signal.aborted) {
      try {
        await this.#follow(controller, this.#fence);
      } catch (error) {
        if (this.#controller !== controller || controller.signal.aborted)
          return;
        const refused =
          error instanceof RuntimeError &&
          error.code === "CHANGE_REQUEST_REFUSED";
        if (
          (error instanceof RuntimeError && error.code === "CANCELLED") ||
          (refused && this.#refusedRetries < MAX_REFUSED_RETRIES)
        ) {
          if (this.#nudged) continue;
          if (refused) this.#refusedRetries += 1;
          await delay(this.#retryDelayMs, controller.signal);
          this.#retryDelayMs = Math.min(this.#retryDelayMs * 2, RETRY_MAX_MS);
          continue;
        }
        // Everything else is terminal for this mount: a torn or unlineaged
        // batch means the base is wrong, and retrying it would only ask the
        // server for the same impossible continuation.
        this.#controller = undefined;
        this.#failure = error instanceof Error ? error.message : String(error);
        this.#live.reject(error);
        this.#options.onFailed?.(error);
        return;
      }
    }
  }

  /**
   * One request under its own controller, chained to the loop's: `stop()`
   * aborts it through the chain, `nudge()` aborts it alone. The nudge flag is
   * cleared as the request is built, so a nudge that lands during an apply is
   * satisfied by this request. Whatever ends the read, the batches that had
   * arrived whole are applied before this returns or throws.
   */
  async #follow(
    loop: AbortController,
    fence: ColumnarChangeFence | undefined,
  ): Promise<void> {
    const poll = new AbortController();
    const forward = () => poll.abort();
    loop.signal.addEventListener("abort", forward, { once: true });
    this.#poll = poll;
    this.#nudged = false;
    const terms = this.#terms;
    const silence = requestedWait(this.#options, fence) + SILENCE_MARGIN_MS;
    const heard = <T>(pending: Promise<T>): Promise<T> =>
      unlessSilent(pending, silence, forward);
    try {
      const response = await heard(
        this.#request(poll.signal, fence, terms),
      ).catch((error: unknown) => {
        throw transportError(error, poll.signal);
      });
      if (
        fence === undefined &&
        !poll.signal.aborted &&
        response.headers.get(REGISTERS_WRITES_HEADER) === "1"
      )
        this.#registering = { poll, planId: terms.planId };
      const reader = response.body?.getReader();
      const splitter = new ChangeBatchSplitter(this.#options.maxBatchBytes);
      // The reader stops while it holds more than one batch's bound, so a
      // mount that applies slower than the server writes holds the server
      // back rather than this page's memory.
      const arrived = new BoundedQueue<Uint8Array>(
        this.#options.maxBatchBytes,
        (batch) => batch.byteLength,
      );
      let received = 0;
      const reading = (async () => {
        try {
          for (;;) {
            await arrived.room();
            const next = reader && (await heard(reader.read()));
            if (!next || next.done) break;
            // One chunk's batches are applied as one group.
            const batches = splitter.push(next.value);
            arrived.push(...batches);
            received += batches.length;
          }
          arrived.close();
        } catch (error) {
          // A body cut by the transport is a hiccup: the batch it cut is
          // dropped and the next request asks again from the mount's cursor.
          arrived.fail(
            error instanceof FrameError
              ? new RuntimeError(
                  error.code === "BATCH_TOO_LARGE"
                    ? "CAPACITY_EXCEEDED"
                    : "CHANGE_STREAM_INVALID",
                  `change response is malformed: ${error.message}`,
                )
              : transportError(error, poll.signal),
          );
        }
      })();
      try {
        for (;;) {
          const batches = await arrived.take();
          // A stopped session applies nothing more.
          if (this.#controller !== loop || batches === undefined) break;
          await this.#publish(batches, fence, terms.planId);
        }
      } finally {
        // Whatever ended the loop, the read ends with it: a mount that
        // refused a batch can apply nothing after it either.
        arrived.cancel(new Error("the change response is no longer read"));
        poll.abort();
        if (reader) await stopReading(reader);
        await reading;
      }
      // A body the server ended inside a batch, or ended with none, is not a
      // response.
      if (splitter.pendingBytes > 0)
        throw new RuntimeError(
          "CHANGE_STREAM_INVALID",
          "change response ended inside a batch",
        );
      if (received === 0)
        throw new RuntimeError(
          "CHANGE_STREAM_INVALID",
          "change endpoint returned an empty response",
        );
    } finally {
      loop.signal.removeEventListener("abort", forward);
      if (this.#poll === poll) this.#poll = undefined;
      if (this.#registering?.poll === poll) {
        this.#registering = undefined;
        this.#relied = false;
      }
    }
  }

  /** Applies one group and moves the session to where the mount now is. */
  async #publish(
    batches: readonly Uint8Array[],
    fence: ColumnarChangeFence | undefined,
    planId: string,
  ): Promise<void> {
    if (fence && this.#catchUpBatches + batches.length > MAX_CATCH_UP_BATCHES)
      throw new CatchUpLimitError();
    const applied = await this.#mount.applyChangeBatches(batches, {
      ...(fence ? { fence } : {}),
      ...(planId === this.#options.planId ? {} : { planId }),
    });
    // The mount is the authority on where it now is. Trusting the response
    // instead would let a rejected batch and an accepted one look alike.
    const cursor = applied.state.cursor;
    if (!cursor)
      throw new RuntimeError(
        "INVALID_LIFECYCLE",
        "the mount published a batch without a cursor",
      );
    let reachedFence = false;
    if (fence) {
      // The catch-up may take several fenced batches, but each must move the
      // mount: asking again from the same cursor gets the same answer.
      if (equalBytes(cursor, this.#cursor))
        throw new RuntimeError(
          "CHANGE_STREAM_INVALID",
          "the fenced catch-up made no cursor progress",
        );
      this.#catchUpBatches += batches.length;
      if (equalBytes(cursor, fence.cursor)) {
        this.#fence = undefined;
        reachedFence = true;
      } else if (this.#catchUpBatches === MAX_CATCH_UP_BATCHES)
        throw new CatchUpLimitError();
    }
    this.#cursor = cursor.slice();
    this.#batches += batches.length;
    this.#transactions += applied.transactionCount;
    this.#operations += applied.operationCount;
    this.#options.onPublished?.(applied);
    if (reachedFence) this.#live.resolve();
    this.#retryDelayMs = RETRY_INITIAL_MS;
    this.#refusedRetries = 0;
  }

  async #request(
    signal: AbortSignal,
    fence: ColumnarChangeFence | undefined,
    terms: ColumnarLiveTerms,
  ): Promise<Response> {
    const body = changeRequestBody(
      this.#options,
      this.#cursor,
      fence,
      terms,
      this.#options.pendingMutationIds?.() ?? [],
    );
    const sent = this.#sent;
    this.#sent = undefined;
    if (sent && equalBytes(sent.body, body)) {
      signal.addEventListener("abort", () => sent.abort(), { once: true });
      if (signal.aborted) sent.abort();
      return sent.response;
    }
    sent?.abort();
    return sendChangeRequest(this.#fetch, this.#options.endpoint, body, signal);
  }
}

/**
 * How long a request lets its response stay open. A fenced catch-up never
 * waits for the head, so its wait only bounds how long its response may run. A
 * shorter one would split the catch-up into requests with a gap between each.
 */
function requestedWait(
  options: ColumnarLiveRequestOptions,
  fence: ColumnarChangeFence | undefined,
): number {
  return fence && options.longPollTimeoutMs > 0
    ? MAX_LONG_POLL_TIMEOUT_MS
    : options.longPollTimeoutMs;
}

/** The encoded `ChangeRequest` asking from `cursor`, to `fence` if any. */
function changeRequestBody(
  options: ColumnarLiveRequestOptions,
  cursor: Uint8Array,
  fence: ColumnarChangeFence | undefined,
  terms: ColumnarLiveTerms,
  pendingMutationIds: readonly string[],
): Uint8Array<ArrayBuffer> {
  const startsByTable = new Map(
    fence?.tableStarts.map((start) => [start.tableId, start] as const),
  );
  const wait = requestedWait(options, fence);
  const request = create(change.ChangeRequestSchema, {
    protocolVersion: 1,
    planId: terms.planId,
    fromCursorExclusive: create(change.CursorSchema, { token: cursor }),
    ...(fence
      ? {
          throughCursorInclusive: create(change.CursorSchema, {
            token: fence.cursor,
          }),
        }
      : {}),
    tables: [...options.tableIds].sort().map((tableId) => {
      const snapshotCursor = startsByTable.get(tableId)?.snapshotCursor;
      return create(change.TableSubscriptionSchema, {
        tableId,
        ...(snapshotCursor
          ? {
              shardSnapshotCursor: create(change.CursorSchema, {
                token: snapshotCursor,
              }),
            }
          : {}),
      });
    }),
    authorizationScopeToken: encoder.encode(terms.authorizationScopeToken),
    maxBatchBytes: BigInt(options.maxBatchBytes),
    maxTransactions: MAX_BATCH_TRANSACTIONS,
    longPollTimeoutMs: wait,
    clientInstanceId: options.clientInstanceId,
    deviceId: options.deviceId,
    acceptTransactionFragmentation: true,
    acceptRevocationBarrier: options.acceptRevocationBarrier === true,
    // A catch-up's batches may fold the transactions they cover, sending each
    // row they change once, so a row written many times since the cut crosses
    // the wire once.
    acceptCompactedBatches: fence !== undefined,
    pendingMutationIds: [...new Set(pendingMutationIds)].sort(),
    // The wait is how long an open response may stay open, so a request
    // without one asks for one batch.
    stream: wait > 0,
  });
  return toBinary(change.ChangeRequestSchema, request);
}

/** Sends one change request; a refused one throws what its refusal means. */
async function sendChangeRequest(
  fetch: typeof globalThis.fetch,
  endpoint: string,
  body: Uint8Array<ArrayBuffer>,
  signal: AbortSignal,
): Promise<Response> {
  let response: Response;
  try {
    response = await fetch(endpoint, {
      method: "POST",
      headers: {
        "content-type": CHANGE_MEDIA_TYPE,
        accept: CHANGE_MEDIA_TYPE,
      },
      body,
      signal,
    });
  } catch (error) {
    throw transportError(error, signal);
  }
  if (!response.ok) {
    const refusal = await readErrorFrame(response, signal);
    // The refusal's `resnapshotRequired` outranks the status: the server
    // sends those refusals as 401, 409 or 410, and a status rule would
    // report a client that merely fell behind as an integrity failure. An
    // authorization refusal is named apart, because its rebuild needs a
    // fresh grant.
    throw new RuntimeError(
      refusal?.code === change.StreamErrorCode.AUTHORIZATION_CHANGED
        ? "AUTHORIZATION_EXPIRED"
        : refusal?.resnapshotRequired
          ? "RESNAPSHOT_REQUIRED"
          : response.status >= 500 || response.status === 429
            ? "CANCELLED"
            : refusal
              ? "CHANGE_STREAM_INVALID"
              : "CHANGE_REQUEST_REFUSED",
      `change request failed with HTTP ${response.status}${describeRefusal(refusal)}`,
    );
  }
  return response;
}

/** Only fetch and its body can turn a TypeError or nudge into a retry. */
function transportError(error: unknown, signal: AbortSignal): unknown {
  if (
    error instanceof TypeError ||
    (signal.aborted &&
      error instanceof DOMException &&
      error.name === "AbortError")
  )
    return new RuntimeError("CANCELLED", error.message);
  return error;
}

/**
 * Reads the one framed `StreamError` the endpoint answers a refused request
 * with. A body that is missing, oversized, or not exactly one error frame
 * yields nothing, so an unreadable refusal cannot decide whether a rebuild is
 * required.
 */
async function readErrorFrame(
  response: Response,
  signal: AbortSignal,
): Promise<change.StreamError | undefined> {
  const reader = response.body?.getReader();
  if (!reader) return undefined;
  try {
    const decoder = new FrameDecoder(
      change.ChangeStreamFrameSchema,
      MAX_ERROR_BODY_BYTES,
    );
    let bytes = 0;
    let refusal: change.StreamError | undefined;
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      bytes += value.byteLength;
      if (bytes > MAX_ERROR_BODY_BYTES) return undefined;
      for (const { body } of decoder.push(value)) {
        if (refusal || body.case !== "error") return undefined;
        refusal = body.value;
      }
    }
    decoder.finish();
    return refusal;
  } catch (error) {
    if (signal.aborted) throw transportError(error, signal);
    return undefined;
  } finally {
    await stopReading(reader);
  }
}

function describeRefusal(error: change.StreamError | undefined): string {
  if (!error) return "";
  return `: ${change.StreamErrorCode[error.code] ?? error.code} ${error.message}`;
}
