import { describe, expect, it, vi } from "vitest";
import { SyncError } from "../error.js";
import {
  MutationSubmissionError,
  type MutationResult,
  type MutationStatus,
} from "../mutation.js";
import { MutationTracker } from "./mutation-tracker.js";
import { MAX_RETAINED_MUTATION_STATUSES } from "./mutation-tracking.js";

const mutationId = "write-1";
const target = { mutationId, rows: [] };
const accepted = {
  mutationId,
  state: "awaiting_canonical_echo",
  message: "committed",
} as const;

function session(resends = 0) {
  let activation = 1;
  const epoch = new AbortController();
  const held = new Set<string>();
  const drop = vi.fn(async () => {});
  const ready = vi.fn(async () => activation);
  const tracker = new MutationTracker({
    mutationResends: { count: resends, delayMs: 250 },
    active: () => activation,
    ready,
    signal: () => epoch.signal,
    hasHeldEcho: (id) => held.has(id),
    drop,
    fail: vi.fn(),
    planEnded: vi.fn(),
  });
  const prepare = vi.fn(async () => async () => accepted);
  return {
    tracker,
    held,
    drop,
    prepare,
    ready,
    submit(send: () => Promise<MutationResult>) {
      prepare.mockResolvedValueOnce(send as () => Promise<typeof accepted>);
      const write = { activation, target, prepare };
      tracker.submitting(target);
      return tracker.submit(write);
    },
    reset() {
      activation++;
      epoch.abort();
      tracker.abandon("reset");
    },
  };
}

describe("mutation reconciliation", () => {
  it("settles from a held echo but waits for paint to publish it", async () => {
    const { tracker, held, submit, prepare } = session(1);
    const states: MutationStatus["state"][] = [];
    tracker.subscribeAll(({ state }) => states.push(state));
    const reply = Promise.withResolvers<MutationResult>();
    const write = submit(() => reply.promise);
    await Promise.resolve();
    held.add(mutationId);
    reply.reject(new Error("lost response"));
    await expect(write).resolves.toMatchObject({ state: "already_canonical" });
    await expect(tracker.retry(mutationId)).resolves.toMatchObject({
      state: "already_canonical",
    });
    expect(prepare).toHaveBeenCalledOnce();
    expect(states).toEqual(["submitting"]);
    expect(tracker.hasPending).toBe(true);
    held.clear();
    tracker.confirm(mutationId);
    expect(states).toEqual(["submitting", "canonical"]);
    expect(tracker.hasPending).toBe(false);
  });

  it("joins a waiting resend and keeps the write pending until its echo", async () => {
    const { tracker, submit, prepare } = session(1);
    vi.useFakeTimers();
    try {
      const write = submit(async () => {
        throw new Error("lost response");
      });
      await vi.advanceTimersByTimeAsync(0);
      expect(tracker.status(mutationId)?.state).toBe("ambiguous");
      const retry = tracker.retry(mutationId);
      expect(await Promise.all([write, retry])).toEqual([accepted, accepted]);
      expect(prepare).toHaveBeenCalledTimes(2);
      expect(vi.getTimerCount()).toBe(0);
      expect(tracker.hasPending).toBe(true);
      tracker.confirm(mutationId);
      expect(tracker.hasPending).toBe(false);
    } finally {
      vi.useRealTimers();
    }
  });

  it.each(["ambiguous", "retryable"])(
    "stops advertising a retry when reset discards the %s write",
    async (state) => {
      const { submit, tracker, reset, prepare } = session();
      await expect(
        submit(async () => {
          if (state === "ambiguous") throw new Error("lost response");
          return {
            mutationId,
            state: "retryable",
            message: "busy",
            retryAfterMs: 1n,
          };
        }),
      ).rejects.toMatchObject({ recovery: "retry" });
      expect(tracker.status(mutationId)?.state).toBe(state);
      expect(tracker.hasPending).toBe(true);
      reset();
      expect(tracker.status(mutationId)).toMatchObject({
        state: "ambiguous",
        error: { code: "MUTATION_AMBIGUOUS", recovery: "none" },
      });
      expect(tracker.hasPending).toBe(false);
      await expect(tracker.retry(mutationId)).rejects.toMatchObject({
        code: "MUTATION_REJECTED",
      });
      expect(prepare).toHaveBeenCalledOnce();
    },
  );

  it("keeps the reset status if the batch refusal arrives later", async () => {
    const { submit, tracker, reset, drop } = session();
    const reply = Promise.withResolvers<MutationResult>();
    const write = submit(() => reply.promise);
    await Promise.resolve();
    reset();
    const abandoned = tracker.status(mutationId);
    const refusal = new MutationSubmissionError(
      mutationId,
      "MUTATION_REJECTED",
      "refused",
    );
    reply.reject(refusal);
    await expect(write).rejects.toBe(refusal);
    expect(tracker.status(mutationId)).toBe(abandoned);
    expect(drop).not.toHaveBeenCalled();
  });

  it("reports a resent write's echo that arrives while its grant fails", async () => {
    const { tracker, submit, prepare } = session();
    await expect(
      submit(async () => {
        throw new Error("lost response");
      }),
    ).rejects.toMatchObject({ recovery: "retry" });
    prepare.mockImplementationOnce(async () => {
      tracker.confirm(mutationId);
      throw new Error("no grant");
    });
    await expect(tracker.retry(mutationId)).resolves.toMatchObject({
      state: "already_canonical",
    });
    expect(tracker.status(mutationId)?.state).toBe("canonical");
  });

  it("offers no retry of a resend whose grant fails after a reset", async () => {
    const { tracker, submit, prepare, reset } = session();
    await expect(
      submit(async () => {
        throw new Error("lost response");
      }),
    ).rejects.toMatchObject({ recovery: "retry" });
    prepare.mockImplementationOnce(async () => {
      reset();
      throw new Error("no grant");
    });
    await expect(tracker.retry(mutationId)).rejects.toMatchObject({
      recovery: "none",
    });
  });

  it("cancels the POST if a submitting listener resets the session", async () => {
    const { submit, tracker, reset } = session();
    tracker.subscribeAll(({ state }) => {
      if (state === "submitting") reset();
    });
    const send = vi.fn(async () => accepted);
    await expect(submit(send)).rejects.toMatchObject({ code: "CANCELLED" });
    expect(send).not.toHaveBeenCalled();
  });

  it("does not join an earlier activation's POST on retry after reset", async () => {
    const { submit, tracker, reset } = session();
    const reply = Promise.withResolvers<MutationResult>();
    const write = submit(() => reply.promise);
    await Promise.resolve();
    reset();
    const retry = tracker.retry(mutationId);
    reply.resolve(accepted);
    await expect(retry).rejects.toMatchObject({ code: "MUTATION_REJECTED" });
    await expect(write).resolves.toEqual(accepted);
    expect(tracker.status(mutationId)?.state).toBe("ambiguous");
    expect(tracker.hasPending).toBe(false);
  });

  it("refuses a retry whose original activation disappeared while waiting for ready", async () => {
    const { submit, tracker, ready, reset, prepare } = session();
    await expect(
      submit(async () => {
        throw new Error("lost response");
      }),
    ).rejects.toMatchObject({ recovery: "retry" });
    const replacement = Promise.withResolvers<number>();
    ready.mockReturnValueOnce(replacement.promise);
    const retry = tracker.retry(mutationId);
    reset();
    replacement.resolve(2);
    await expect(retry).rejects.toMatchObject({
      code: "MUTATION_AMBIGUOUS",
      recovery: "none",
    });
    expect(prepare).toHaveBeenCalledOnce();
  });

  it("refuses retries after close even for an already confirmed write", async () => {
    const { submit, tracker } = session();
    await submit(async () => accepted);
    tracker.confirm(mutationId);
    const closed = new SyncError("CLOSED", "client", "none", "closed");
    tracker.close(closed);
    await expect(tracker.retry(mutationId)).rejects.toBe(closed);
  });

  it("keeps the reset status if removing the optimistic write finishes later", async () => {
    const { submit, tracker, reset, drop } = session();
    const dropping: PromiseWithResolvers<void> = Promise.withResolvers();
    const dropped: PromiseWithResolvers<void> = Promise.withResolvers();
    drop.mockImplementation(() => {
      dropping.resolve();
      return dropped.promise;
    });
    const write = submit(async () => ({
      mutationId,
      state: "rejected",
      message: "refused",
    }));
    await dropping.promise;
    reset();
    const abandoned = tracker.status(mutationId);
    dropped.resolve();
    await expect(write).rejects.toMatchObject({ code: "MUTATION_REJECTED" });
    expect(tracker.status(mutationId)).toBe(abandoned);
  });

  it("evicts the oldest settled status with no listener", () => {
    const { tracker } = session();
    tracker.submitting(target);
    const unsubscribe = tracker.subscribe("0", vi.fn());
    for (let i = 0; i < MAX_RETAINED_MUTATION_STATUSES; i++) {
      const id = String(i);
      tracker.submitting({ mutationId: id, rows: [] });
      tracker.confirm(id);
    }
    expect(tracker.status(mutationId)?.state).toBe("submitting");
    expect(tracker.status("0")?.state).toBe("canonical");
    expect(tracker.status("1")).toBeUndefined();
    unsubscribe();
    tracker.submitting({ mutationId: "another", rows: [] });
    expect(tracker.status("0")).toBeUndefined();
  });

  it("returns to the retention limit as pending writes and subscriptions end", () => {
    const { tracker } = session();
    const count = MAX_RETAINED_MUTATION_STATUSES + 2;
    for (let i = 0; i < count; i++)
      tracker.submitting({ mutationId: String(i), rows: [] });
    const stop = tracker.subscribe("0", vi.fn());
    tracker.confirm("0");
    tracker.confirm("1");
    expect(tracker.status("0")?.state).toBe("canonical");
    expect(tracker.status("1")).toBeUndefined();
    stop();
    expect(tracker.status("0")).toBeUndefined();
    tracker.confirm("2");
    expect(tracker.status("2")?.state).toBe("canonical");
  });
});
