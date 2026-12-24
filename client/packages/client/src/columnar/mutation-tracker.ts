import type { SealedSyncClientOptions } from "../client-options.js";
import type { SyncError } from "../error.js";
import {
  freezeMutationResult,
  freezeMutationStatus,
  MutationSubmissionError,
  type MutationAccepted,
  type MutationResult,
  type MutationStatus,
} from "../mutation.js";
import { assertMutationId } from "../mutation-id.js";
import {
  assertObserver,
  ObserverRegistry,
  once,
  reportObserverError,
} from "../observer.js";
import {
  CATCH_UP_COMMAND,
  MAX_MUTATION_RETRY_AFTER_MS,
  MAX_RESUBMITTABLE_MUTATIONS,
  MAX_RETAINED_MUTATION_STATUSES,
  mutationTarget,
  terminal,
  type MutationTarget,
} from "./mutation-tracking.js";
import { AuthUnavailableError, WritePlanEndedError } from "../transport.js";
import { cancelled } from "./session-errors.js";

type Send = () => Promise<MutationResult>;

export interface ResubmittableMutation<Mount> {
  readonly activation: Mount;
  readonly target: MutationTarget;
  /** Each attempt takes fresh credentials though the mutation ID stays the same. */
  readonly prepare: () => Promise<Send>;
}

interface MutationAttempt<Mount> extends ResubmittableMutation<Mount> {
  readonly send: Send;
}

interface MutationSession<Mount> {
  readonly mutationResends: SealedSyncClientOptions["mutationResends"];
  active(): Mount | undefined;
  ready(): Promise<Mount>;
  signal(): AbortSignal;
  hasHeldEcho(mutationId: string): boolean;
  drop(activation: Mount, mutationId: string): Promise<void>;
  fail(error: MutationSubmissionError): void;
  /** Rebuilds the mount from a new plan: the server ended the one it had. */
  planEnded(error: WritePlanEndedError): void;
}

/** Reconciles the server's reply and the canonical echo in either arrival order. */
export class MutationTracker<Mount> {
  readonly #session: MutationSession<Mount>;
  #closed: SyncError | undefined;
  readonly #statuses = new Map<string, MutationStatus>();
  readonly #settling = new Map<string, Promise<MutationAccepted>>();
  /** The writes on the page that no request has carried yet. */
  readonly #unsent = new Set<string>();
  /** Ends the wait before each automatic resend on an echo or `retryMutation`. */
  readonly #resendNow = new Map<string, () => void>();
  readonly #listeners = new Map<string, ObserverRegistry<true>>();
  readonly #allListeners = new Set<(status: MutationStatus) => void>();
  // Keep prepare() for retries. The current send() captures credentials.
  readonly #resubmittable = new Map<string, ResubmittableMutation<Mount>>();

  constructor(session: MutationSession<Mount>) {
    this.#session = session;
  }

  get hasPending(): boolean {
    // An echo can retire the last optimistic delta before the POST finishes.
    if (this.#resubmittable.size) return true;
    for (const status of this.#statuses.values())
      if (!terminal(status)) return true;
    return false;
  }

  status(mutationId: string): MutationStatus | undefined {
    assertMutationId(mutationId);
    return this.#statuses.get(mutationId);
  }

  subscribe(mutationId: string, listener: () => void): () => void {
    assertMutationId(mutationId);
    assertObserver(listener);
    let registry = this.#listeners.get(mutationId);
    if (!registry) {
      registry = new ObserverRegistry<true>();
      this.#listeners.set(mutationId, registry);
    }
    registry.set(listener, true);
    return once(() => {
      registry.delete(listener);
      if (registry.size === 0) {
        this.#listeners.delete(mutationId);
        this.#trimStatuses();
      }
    });
  }

  subscribeAll(listener: (status: MutationStatus) => void): () => void {
    assertObserver(listener);
    this.#allListeners.add(listener);
    return once(() => {
      this.#allListeners.delete(listener);
    });
  }

  submitting(target: MutationTarget): void {
    this.#unsent.add(target.mutationId);
    this.#publish({ ...target, state: "submitting" });
  }

  submit(write: ResubmittableMutation<Mount>): Promise<MutationAccepted> {
    return this.#track(write.target.mutationId, write);
  }

  /** Drops a mutation nobody can resend or ask about. */
  forget(mutationId: string): void {
    this.#resubmittable.delete(mutationId);
    this.#statuses.delete(mutationId);
  }

  /** Resolves on the mutation's echo, and rejects once there can be none. */
  echoed(mutationId: string): Promise<void> {
    return new Promise((resolve, reject) => {
      const settle = (): void => {
        const status = this.#statuses.get(mutationId);
        if (status && !terminal(status)) return;
        stop();
        if (status?.state === "canonical") resolve();
        else
          reject(
            status?.state === "ambiguous"
              ? status.error
              : cancelled("mutation"),
          );
      };
      const stop = this.subscribe(mutationId, settle);
      settle();
    });
  }

  /** A manual retry wakes any automatic resend and joins the same call. */
  async retry(mutationId: string): Promise<MutationAccepted> {
    assertMutationId(mutationId);
    if (this.#closed) throw this.#closed;
    const settling = this.#settling.get(mutationId);
    if (settling) {
      const confirmed = this.#confirmed(mutationId);
      if (confirmed) return confirmed;
      this.#resendNow.get(mutationId)?.();
      return settling;
    }
    return this.#track(mutationId);
  }

  confirm(mutationId: string): void {
    this.#resubmittable.delete(mutationId);
    const status = this.#statuses.get(mutationId);
    if (!status || status.state === "canonical") return;
    const result =
      status.state === "awaiting_canonical_echo"
        ? status.result
        : echoedMutation(mutationId);
    this.#publish({
      ...mutationTarget(status),
      state: "canonical",
      result,
    });
    this.#resendNow.get(mutationId)?.();
  }

  abandon(message: string): void {
    this.#resubmittable.clear();
    for (const [mutationId, status] of this.#statuses) {
      if (
        terminal(status) &&
        status.state !== "retryable" &&
        !(status.state === "ambiguous" && status.error.recovery === "retry")
      )
        continue;
      this.#settling.delete(mutationId);
      if (this.#unsent.delete(mutationId))
        this.#publish({
          ...mutationTarget(status),
          state: "rejected",
          result: {
            mutationId,
            state: "rejected",
            message: "the session ended or rebuilt before this write was sent",
          },
        });
      else this.#withoutRetry(status, message);
    }
  }

  #withoutRetry(status: MutationStatus, message: string): void {
    this.#publish({
      ...mutationTarget(status),
      state: "ambiguous",
      error: new MutationSubmissionError(
        status.mutationId,
        "MUTATION_AMBIGUOUS",
        message,
        { recovery: "none" },
      ),
    });
  }

  close(error: SyncError): void {
    this.#closed = error;
    this.abandon(
      "the session closed before the canonical echo; the mutation may have committed",
    );
  }

  #confirmed(mutationId: string): MutationAccepted | undefined {
    const status = this.#statuses.get(mutationId);
    if (status?.state === "canonical") return status.result;
    // The worker has already removed this delta. Only the page's status
    // waits for the optimistic paint, just as on a successful POST.
    if (this.#session.hasHeldEcho(mutationId))
      return echoedMutation(mutationId);
    return undefined;
  }

  #track(
    mutationId: string,
    first?: ResubmittableMutation<Mount>,
  ): Promise<MutationAccepted> {
    const settling = this.#submitUntilDecided(mutationId, first);
    this.#settling.set(mutationId, settling);
    const forget = () => {
      this.#unsent.delete(mutationId);
      if (this.#settling.get(mutationId) === settling) {
        this.#settling.delete(mutationId);
        this.#trimStatuses();
      }
    };
    settling.then(forget, forget);
    return settling;
  }

  async #submitUntilDecided(
    mutationId: string,
    first?: ResubmittableMutation<Mount>,
  ): Promise<MutationAccepted> {
    const { count, delayMs } = this.#session.mutationResends;
    let write = first ?? (await this.#undecided(mutationId, false));
    let sent = first === undefined;
    for (let resend = 0; ; resend++) {
      if (!("prepare" in write)) return write;
      let delay: number;
      try {
        const attempt = await this.#prepare(write, sent, resend >= count);
        if (!("send" in attempt)) return attempt;
        sent = true;
        const result = await this.#send(attempt);
        if (result.state !== "retryable") return result;
        if (resend >= count)
          throw this.#session.active() === attempt.activation
            ? new MutationSubmissionError(
                mutationId,
                "MUTATION_AMBIGUOUS",
                `the server was temporarily unavailable for ${resend + 1} attempt${resend === 0 ? "" : "s"}; retryMutation resends it`,
              )
            : new MutationSubmissionError(
                mutationId,
                "MUTATION_AMBIGUOUS",
                "the server was temporarily unavailable, and the mount this mutation was submitted on was torn down; the rebuilt rows show whether it landed",
                { recovery: "none" },
              );
        delay = Math.min(
          Number(result.retryAfterMs),
          MAX_MUTATION_RETRY_AFTER_MS,
        );
      } catch (error) {
        if (
          resend >= count ||
          !(error instanceof MutationSubmissionError) ||
          error.code !== "MUTATION_AMBIGUOUS" ||
          error.recovery !== "retry"
        )
          throw error;
        delay = delayMs * 2 ** resend;
      }
      await this.#waitToResend(write.activation, mutationId, delay);
      if (!sent) continue;
      this.#assertStanding(write.activation, mutationId);
      write = await this.#undecided(mutationId, true);
    }
  }

  /**
   * Takes the grant of one attempt. Without one, a write no request has
   * carried did not commit: it is asked for again, and past the `last` attempt
   * the write is refused, which removes it from the page. One a request has
   * carried stays undecided.
   */
  async #prepare(
    write: ResubmittableMutation<Mount>,
    sent: boolean,
    last: boolean,
  ): Promise<MutationAccepted | MutationAttempt<Mount>> {
    const { activation, target } = write;
    const { mutationId } = target;
    // Publishing "submitting" can synchronously reset or close the client.
    const assertActive = (): void => {
      if (this.#session.active() !== activation)
        throw cancelled("mutation", sent ? "none" : "retry");
    };
    assertActive();
    let send: Send;
    try {
      send = await write.prepare();
    } catch (error) {
      assertActive();
      const confirmed = this.#confirmed(mutationId);
      if (confirmed) return confirmed;
      const cause = error instanceof Error ? error.message : String(error);
      if (sent || (!last && error instanceof AuthUnavailableError))
        throw new MutationSubmissionError(
          mutationId,
          "MUTATION_AMBIGUOUS",
          `the mutation may have committed, and was not sent again: ${cause}`,
          { cause: error },
        );
      const refusal = new MutationSubmissionError(
        mutationId,
        "MUTATION_REJECTED",
        `the mutation was not sent: ${cause}`,
        { cause: error },
      );
      return { ...write, send: () => Promise.reject(refusal) };
    }
    assertActive();
    if (sent) {
      // The echo can arrive during credential refresh. Never reopen that write.
      const confirmed = this.#confirmed(mutationId);
      if (confirmed) return confirmed;
      this.#publish({ ...target, state: "submitting" });
      assertActive();
    }
    this.#unsent.delete(mutationId);
    return { ...write, send };
  }

  async #undecided(
    mutationId: string,
    automatic: boolean,
  ): Promise<MutationAccepted | ResubmittableMutation<Mount>> {
    const accepted = this.#confirmed(mutationId);
    if (accepted) return accepted;
    const resubmittable = this.#resubmittable.get(mutationId);
    // On eviction the original POST may have committed. Only a new request
    // to retry a missing envelope can be rejected outright.
    if (!resubmittable)
      throw automatic
        ? new MutationSubmissionError(
            mutationId,
            "MUTATION_AMBIGUOUS",
            `mutation ${mutationId} is undecided and the client no longer holds it to resend; the rows show whether it landed`,
            { recovery: "none" },
          )
        : new MutationSubmissionError(
            mutationId,
            "MUTATION_REJECTED",
            `mutation ${mutationId} has no submission awaiting a retry`,
          );
    const activation = await this.#session.ready();
    if (resubmittable.activation !== activation)
      // The base cursor and scope token belong to the previous activation.
      throw new MutationSubmissionError(
        mutationId,
        "MUTATION_AMBIGUOUS",
        `mutation ${mutationId} was submitted before the current activation`,
        { recovery: "none" },
      );
    return resubmittable;
  }

  async #waitToResend(
    activation: Mount,
    mutationId: string,
    ms: number,
  ): Promise<void> {
    if (this.#confirmed(mutationId)) return;
    const signal = this.#session.signal();
    if (this.#session.active() === activation && !signal.aborted)
      await new Promise<void>((resolve) => {
        const done = (): void => {
          clearTimeout(timer);
          signal.removeEventListener("abort", done);
          this.#resendNow.delete(mutationId);
          resolve();
        };
        const timer = setTimeout(done, ms);
        signal.addEventListener("abort", done, { once: true });
        this.#resendNow.set(mutationId, done);
      });
  }

  #assertStanding(activation: Mount, mutationId: string): void {
    if (this.#session.active() !== activation && !this.#confirmed(mutationId))
      throw new MutationSubmissionError(
        mutationId,
        "MUTATION_AMBIGUOUS",
        "the mount this mutation was submitted on was torn down before the server decided it; the rebuilt rows show whether it landed",
        { recovery: "none" },
      );
  }

  async #send(
    attempt: MutationAttempt<Mount>,
  ): Promise<
    MutationAccepted | Extract<MutationResult, { state: "retryable" }>
  > {
    const { activation, target } = attempt;
    const { mutationId } = target;
    let result: MutationResult;
    let refusal: MutationSubmissionError | undefined;
    try {
      result = await attempt.send();
    } catch (error) {
      if (
        !(error instanceof MutationSubmissionError) ||
        error.code !== "MUTATION_REJECTED"
      )
        return this.#failed(attempt, error);
      // A refused batch and a refused row both remove the optimistic write.
      refusal = error;
      result = { mutationId, state: "rejected", message: error.message };
    }
    if (result.state !== "retryable") this.#resubmittable.delete(mutationId);
    if (
      result.state === "awaiting_canonical_echo" ||
      result.state === "already_canonical"
    ) {
      // Even a replay receipt can arrive before the echo replaces the delta.
      if (
        this.#session.active() === activation &&
        this.#statuses.get(mutationId)?.state === "submitting"
      )
        this.#publish({
          ...target,
          state: "awaiting_canonical_echo",
          result,
        });
      return result;
    }
    const confirmed = this.#confirmed(mutationId);
    if (confirmed) return confirmed;
    if (result.state === "retryable") {
      if (this.#session.active() === activation) {
        if (this.#retain(attempt))
          this.#publish({ ...target, state: "retryable", result });
      }
      return result;
    }

    if (this.#session.active() === activation) {
      await this.#session.drop(activation, mutationId);
      // A reset or echo during the drop has already published the new status.
      const echoed = this.#confirmed(mutationId);
      if (echoed) return echoed;
      if (this.#session.active() === activation) {
        if (result.state === "conflict")
          this.#publish({ ...target, state: "conflict", result });
        else this.#publish({ ...target, state: "rejected", result });
        if (refusal instanceof WritePlanEndedError)
          this.#session.planEnded(refusal);
      }
    }
    if (result.state === "conflict")
      throw new MutationSubmissionError(
        mutationId,
        "MUTATION_CONFLICT",
        result.message,
        { conflict: result.conflict },
      );
    if (refusal) throw refusal;
    throw new MutationSubmissionError(
      mutationId,
      "MUTATION_REJECTED",
      result.message,
      result.rejectionCode === undefined
        ? undefined
        : { rejectionCode: result.rejectionCode },
    );
  }

  #failed(attempt: MutationAttempt<Mount>, error: unknown): MutationAccepted {
    const { activation, target } = attempt;
    const { mutationId } = target;
    const failure =
      error instanceof MutationSubmissionError
        ? error
        : new MutationSubmissionError(
            mutationId,
            "MUTATION_AMBIGUOUS",
            "mutation submission failed; the mutation may have committed",
            { cause: error },
          );
    // The echo can beat even a lost response. A credential failure still
    // stops the session, but cannot undo the confirmed write.
    const confirmed = this.#confirmed(mutationId);
    if (confirmed) {
      if (failure.code !== "AUTH_FAILED") return confirmed;
    } else if (this.#session.active() !== activation) {
      if (failure.code === "MUTATION_AMBIGUOUS")
        throw new MutationSubmissionError(
          mutationId,
          "MUTATION_AMBIGUOUS",
          "the mount this mutation was submitted on was torn down before its submission settled; the mutation may have committed",
          { cause: failure, recovery: "none" },
        );
    } else {
      if (failure.recovery === "none") this.#resubmittable.delete(mutationId);
      else if (!this.#retain(attempt)) throw failure;
      this.#publish({
        ...target,
        state: "ambiguous",
        error: failure,
      });
    }
    if (failure.code === "AUTH_FAILED" && this.#session.active() === activation)
      this.#session.fail(failure);
    throw failure;
  }

  #retain({
    activation,
    target,
    prepare,
  }: ResubmittableMutation<Mount>): boolean {
    const { mutationId } = target;
    if (
      !this.#resubmittable.has(mutationId) &&
      this.#resubmittable.size >= MAX_RESUBMITTABLE_MUTATIONS
    ) {
      const oldest = this.#resubmittable.keys().next();
      if (!oldest.done) {
        this.#resubmittable.delete(oldest.value);
        const status = this.#statuses.get(oldest.value);
        if (
          status &&
          (status.state === "ambiguous" || status.state === "retryable")
        )
          this.#withoutRetry(
            status,
            "the client reached its retry limit for undecided writes. The optimistic change remains until its echo or a rebuild",
          );
      }
    }
    // An eviction listener can synchronously reset the client.
    if (this.#session.active() !== activation) return false;
    this.#resubmittable.set(mutationId, { activation, target, prepare });
    return true;
  }

  #publish(status: MutationStatus): void {
    const frozen = freezeMutationStatus(status);
    this.#statuses.set(status.mutationId, frozen);
    this.#listeners.get(status.mutationId)?.notify();
    if (status.command === CATCH_UP_COMMAND) return this.#trimStatuses();
    for (const listener of [...this.#allListeners])
      try {
        listener(frozen);
      } catch (error) {
        reportObserverError(error);
      }
    this.#trimStatuses();
  }

  #trimStatuses(): void {
    if (this.#statuses.size <= MAX_RETAINED_MUTATION_STATUSES) return;
    for (const [mutationId, status] of this.#statuses) {
      if (
        !terminal(status) ||
        this.#settling.has(mutationId) ||
        this.#listeners.has(mutationId)
      )
        continue;
      this.#statuses.delete(mutationId);
      if (this.#statuses.size <= MAX_RETAINED_MUTATION_STATUSES) return;
    }
  }
}

function echoedMutation(mutationId: string): MutationAccepted {
  return freezeMutationResult({
    mutationId,
    state: "already_canonical" as const,
    message: "mutation was observed in the canonical change stream",
  });
}
