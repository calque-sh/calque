import { change } from "@calque/protocol";
import { fromBinary } from "@bufbuild/protobuf";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { stubBrowserFeatures } from "../browser.fixture.js";
import { createGeneratedClientSchema } from "../client-options.js";
import type { SyncClient } from "../client.js";
import type { CommandExecutor, CommandRequest } from "../command.js";
import type { CollectionDrafts } from "../facade/types.js";
import { MutationSubmissionError, type MutationAccepted } from "../mutation.js";
import {
  controllableLongPoll,
  descriptor,
  makeClient,
  NO_AUTOMATIC_RESENDS,
  plan,
  settled,
  until,
  type Collections,
  type FakeWorker,
} from "./session.fixture.js";

type Execute = (
  name: string,
  input?: unknown,
  options?: {
    readonly optimistic?: (db: CollectionDrafts<Collections>) => void;
  },
) => Promise<MutationAccepted>;

const accepting: CommandExecutor = ({ mutationId }) =>
  Promise.resolve({ protocol: 1, mutationId, outcome: "accepted" });

/** A ready client whose backend is `executor`, with a hand-answered poll. */
async function commandClient(
  executor: CommandExecutor | undefined,
  options: Record<string, unknown> = {},
) {
  const requests: CommandRequest[] = [];
  const poll = controllableLongPoll();
  const { client, worker } = makeClient(
    plan(),
    poll.fetcher,
    undefined,
    undefined,
    {
      schema: createGeneratedClientSchema<Collections>({
        ...descriptor,
        commands: ["close-issue", "archive"],
      }),
      ...(executor === undefined
        ? {}
        : {
            commandExecutor: ((request, context) => {
              requests.push(request);
              return executor(request, context);
            }) satisfies CommandExecutor,
          }),
      ...options,
    },
  );
  expect(await settled(client)).toEqual({ state: "ready" });
  return {
    client,
    worker,
    poll,
    requests,
    execute: client.execute as unknown as Execute,
  };
}

const mutateRequest = (worker: FakeWorker) =>
  worker.requests.find(({ type }) => type === "mutate");

const pendingId = (worker: FakeWorker) =>
  mutateRequest(worker)?.mutationId as string;

const failure = async (call: Promise<unknown>) => {
  const error = await call.then(
    () => undefined,
    (thrown: unknown) => thrown,
  );
  expect(error).toBeInstanceOf(MutationSubmissionError);
  return error as MutationSubmissionError;
};

async function close(client: SyncClient<Collections>): Promise<void> {
  await client.close();
}

describe("backend commands", () => {
  beforeEach(() => {
    stubBrowserFeatures();
  });
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  it("shows the rows optimistic writes, sends the request, and confirms on the echo", async () => {
    const { client, worker, poll, requests, execute } =
      await commandClient(accepting);
    const seen: unknown[] = [];
    client.subscribeMutations((status) => seen.push(status));
    const accepted = await execute(
      "close-issue",
      { issue: "7", note: undefined },
      {
        optimistic: (db) => {
          // `issues` has no command of its own.
          db.issues.update({ id: 7n }, { title: "closed" });
          db.events.insert({ id: 9n, level: "info" });
        },
      },
    );

    const mutationId = pendingId(worker);
    const rows = [
      { collection: "issues", key: { id: 7n } },
      { collection: "events", key: { id: 9n } },
    ];
    expect(accepted).toEqual({
      mutationId,
      state: "awaiting_canonical_echo",
      message: "the application's backend committed the command",
    });
    const operations = (mutateRequest(worker)?.operations as Uint8Array[]).map(
      (bytes) => fromBinary(change.OperationSchema, bytes),
    );
    expect(operations.map(({ tableId, kind }) => [tableId, kind])).toEqual([
      ["public.issues", change.OperationKind.UPDATE_PATCH],
      ["public.events", change.OperationKind.INSERT_FULL_ROW],
    ]);
    const { source, authorization } = plan() as {
      source: Record<string, unknown>;
      authorization: Record<string, unknown>;
    };
    expect(requests).toEqual([
      {
        protocol: 1,
        mutationId,
        command: "close-issue",
        input: { issue: "7" },
        sourceEpoch: source.sourceEpoch,
        authorizationGeneration: source.authorizationGeneration,
        policyHash: authorization.policyHash,
        scopeHash: authorization.scopeHash,
        deviceId: "device-a",
        clientInstanceId: expect.any(String),
      },
    ]);
    await until(() => poll.open === 1, "the poll carrying the pending id");
    const asked = poll.requests.at(-1);
    expect(asked?.pendingMutationIds).toEqual([mutationId]);
    expect(requests[0]?.clientInstanceId).toBe(asked?.clientInstanceId);

    expect(client.mutationStatus(mutationId)).toEqual({
      mutationId,
      command: "close-issue",
      rows,
      state: "awaiting_canonical_echo",
      result: accepted,
    });
    poll.answer();
    await until(
      () => client.mutationStatus(mutationId)?.state === "canonical",
      "the echo",
    );
    expect(seen).toMatchObject(
      ["submitting", "awaiting_canonical_echo", "canonical"].map((state) => ({
        mutationId,
        command: "close-issue",
        rows,
        state,
      })),
    );
    expect(worker.pendingIds).toEqual([]);
    await close(client);
  });

  it("confirms a command that shows no row, and gives one without input null", async () => {
    const { client, worker, poll, requests, execute } =
      await commandClient(accepting);
    await execute("archive");
    const mutationId = pendingId(worker);
    expect(requests[0]?.input).toBeNull();
    expect(mutateRequest(worker)?.operations).toEqual([]);
    expect(client.mutationStatus(mutationId)?.rows).toEqual([]);
    await until(() => poll.open === 1, "the poll carrying the pending id");
    poll.answer();
    await until(
      () => client.mutationStatus(mutationId)?.state === "canonical",
      "the echo",
    );
    await close(client);
  });

  it("drops the rows of a rejected command and gives its code", async () => {
    const { client, worker, execute } = await commandClient(({ mutationId }) =>
      Promise.resolve({
        protocol: 1,
        mutationId,
        outcome: "rejected",
        code: "already-closed",
        message: "issue 7 is closed",
      }),
    );
    const error = await failure(
      execute("close-issue", null, {
        optimistic: (db) => {
          db.issues.delete({ id: 7n });
        },
      }),
    );
    const mutationId = pendingId(worker);
    expect(error).toMatchObject({
      code: "MUTATION_REJECTED",
      recovery: "none",
      mutationId,
      message: "issue 7 is closed",
      rejectionCode: "already-closed",
    });
    expect(worker.pendingIds).toEqual([]);
    expect(client.mutationStatus(mutationId)).toMatchObject({
      command: "close-issue",
      state: "rejected",
      result: { rejectionCode: "already-closed", message: "issue 7 is closed" },
    });
    await close(client);
  });

  it("sends the same request again after an executor that threw, one that answered nothing, and a retry", async () => {
    let attempts = 0;
    const { client, worker, requests, execute } = await commandClient(
      (request, context) => {
        attempts += 1;
        // What an executor does to its request is its own business.
        (request as { command: string }).command = "spoiled";
        if (attempts === 1) throw new TypeError("no network");
        if (attempts === 2) return Promise.resolve(undefined as never);
        if (attempts === 3)
          return Promise.resolve({
            protocol: 1,
            mutationId: request.mutationId,
            outcome: "retry",
          });
        return accepting(request, context);
      },
      { mutationResendDelayMs: 1 },
    );
    const seen: string[] = [];
    client.subscribeMutations(({ state }) => seen.push(state));
    await expect(execute("archive", [1, "two"])).resolves.toMatchObject({
      state: "awaiting_canonical_echo",
    });
    expect(attempts).toBe(4);
    const sent = requests.map((request) => ({
      ...request,
      command: "archive",
    }));
    expect(new Set(sent.map((request) => JSON.stringify(request))).size).toBe(
      1,
    );
    expect(seen).toEqual([
      "submitting",
      "ambiguous",
      "submitting",
      "ambiguous",
      "submitting",
      "retryable",
      "submitting",
      "awaiting_canonical_echo",
    ]);
    expect(worker.pendingIds).toHaveLength(1);
    await close(client);
  });

  it("keeps an undecided command for retryMutation", async () => {
    let failing = true;
    const { client, worker, requests, execute } = await commandClient(
      (request, context) => {
        if (failing) return Promise.reject(new TypeError("no network"));
        return accepting(request, context);
      },
      NO_AUTOMATIC_RESENDS,
    );
    const error = await failure(execute("archive", { all: true }));
    expect(error).toMatchObject({
      code: "MUTATION_AMBIGUOUS",
      recovery: "retry",
      cause: new TypeError("no network"),
    });
    expect(worker.pendingIds).toEqual([error.mutationId]);
    failing = false;
    await expect(client.retryMutation(error.mutationId)).resolves.toMatchObject(
      { state: "awaiting_canonical_echo" },
    );
    expect(requests[1]).toEqual(requests[0]);
    await close(client);
  });

  it("stops waiting for an executor after 30 seconds, and aborts its signal", async () => {
    const signals: AbortSignal[] = [];
    const { client, execute } = await commandClient((_request, { signal }) => {
      signals.push(signal);
      return new Promise(() => undefined);
    }, NO_AUTOMATIC_RESENDS);
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    const call = failure(execute("archive"));
    await vi.waitFor(() => {
      expect(signals).toHaveLength(1);
    });
    expect(signals[0]?.aborted).toBe(false);
    await vi.advanceTimersByTimeAsync(30_000);
    expect(signals[0]?.aborted).toBe(true);
    expect(await call).toMatchObject({
      code: "MUTATION_AMBIGUOUS",
      recovery: "retry",
    });
    vi.useRealTimers();
    await close(client);
  });

  it("never resends a command whose page is of an earlier enrollment", async () => {
    const { client, worker, requests, execute } = await commandClient(
      ({ mutationId }) =>
        Promise.resolve({ protocol: 1, mutationId, outcome: "stale" }),
      { mutationResendDelayMs: 1 },
    );
    const error = await failure(execute("archive"));
    expect(error).toMatchObject({
      code: "MUTATION_AMBIGUOUS",
      recovery: "none",
    });
    expect(requests).toHaveLength(1);
    // The echo may still name it, so its rows stay until the mount goes.
    expect(worker.pendingIds).toEqual([error.mutationId]);
    await expect(client.retryMutation(error.mutationId)).rejects.toMatchObject({
      code: "MUTATION_REJECTED",
    });
    expect(requests).toHaveLength(1);
    await close(client);
  });

  it.each<[string, (mutationId: string) => unknown]>([
    ["null", () => null],
    [
      "another protocol",
      (mutationId) => ({ protocol: 2, mutationId, outcome: "accepted" }),
    ],
    [
      "another mutation's",
      () => ({
        protocol: 1,
        mutationId: crypto.randomUUID(),
        outcome: "accepted",
      }),
    ],
    [
      "an unknown outcome",
      (mutationId) => ({ protocol: 1, mutationId, outcome: "done" }),
    ],
    [
      "a rejection without a code",
      (mutationId) => ({
        protocol: 1,
        mutationId,
        outcome: "rejected",
        message: "no",
      }),
    ],
    [
      "a rejection without a message",
      (mutationId) => ({
        protocol: 1,
        mutationId,
        outcome: "rejected",
        code: "no",
      }),
    ],
  ])(
    "leaves a command undecided on an answer that is %s",
    async (_name, answer) => {
      const { client, worker, execute } = await commandClient(
        ({ mutationId }) => Promise.resolve(answer(mutationId) as never),
        NO_AUTOMATIC_RESENDS,
      );
      const error = await failure(execute("archive"));
      expect(error).toMatchObject({
        code: "MUTATION_AMBIGUOUS",
        recovery: "retry",
      });
      expect(worker.pendingIds).toEqual([error.mutationId]);
      await close(client);
    },
  );

  it("refuses what it cannot send before it shows or sends anything", async () => {
    const { client, worker, requests, execute } =
      await commandClient(accepting);
    const self: Record<string, unknown> = {};
    self.self = self;
    const refused: readonly [Promise<unknown>, RegExp][] = [
      [execute("close-issues"), /not a backend command/u],
      [execute("archive", 1n), /must be JSON/u],
      [execute("archive", self), /must be JSON/u],
      [execute("archive", () => undefined), /must be JSON/u],
      [execute("archive", "é".repeat(512 * 1024)), /1 MiB/u],
      [execute("archive", null, { other: 1 } as never), /no other option/u],
      [
        execute("archive", null, { optimistic: "row" as never }),
        /must be a function/u,
      ],
      [
        execute("archive", null, {
          optimistic: (db) => {
            db.events.update({ id: 1n }, { level: 5 as never });
          },
        }),
        /events\.level must be a string/u,
      ],
      [
        execute("archive", null, {
          optimistic: () => {
            throw new RangeError("the application's own");
          },
        }),
        /the application's own/u,
      ],
    ];
    for (const [call, message] of refused)
      await expect(call).rejects.toThrow(message);
    expect(mutateRequest(worker)).toBeUndefined();
    expect(requests).toEqual([]);
    await close(client);
  });

  it("refuses to execute without a commandExecutor", async () => {
    const { client, execute } = await commandClient(undefined);
    await expect(execute("archive")).rejects.toThrow(/commandExecutor/u);
    await close(client);
  });

  it("refuses every name when the schema has no command", async () => {
    const { client, execute } = await commandClient(accepting, {
      schema: createGeneratedClientSchema<Collections>(descriptor),
    });
    await expect(execute("archive")).rejects.toThrow(/not a backend command/u);
    await close(client);
  });
});
