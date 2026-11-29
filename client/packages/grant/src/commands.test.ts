import { describe, expect, it, vi } from "vitest";

import {
  CommandRejected,
  executeCommand,
  type CommandAnswer,
  type ExecuteCommandOptions,
} from "./commands.js";

const MUTATION = "0192f3a4-0000-4000-8000-000000000001";
const REQUEST = Object.freeze({
  protocol: 1,
  mutationId: MUTATION,
  command: "issue.close",
  input: { id: "7" },
});
const ACCEPTED = { protocol: 1, mutationId: MUTATION, outcome: "accepted" };

type Commands = ExecuteCommandOptions<string>["commands"];

/** A database whose transactions are named, with what became of each. */
function database(accept: () => boolean = () => true) {
  const log: string[] = [];
  return {
    log,
    async transaction(work: (transaction: string) => Promise<void>) {
      log.push("begin");
      try {
        await work("tx");
      } catch (error) {
        log.push("rollback");
        throw error;
      }
      log.push("commit");
    },
    accept: vi.fn<ExecuteCommandOptions<string>["accept"]>(async () =>
      accept(),
    ),
  };
}

function execute(
  db: Pick<ExecuteCommandOptions<string>, "transaction" | "accept">,
  run: Commands[string] = () => Promise.resolve(),
  request: unknown = REQUEST,
): Promise<CommandAnswer> {
  return executeCommand(request, {
    principal: "user-1",
    transaction: db.transaction,
    accept: db.accept,
    commands: { "issue.close": run },
  });
}

function sqlError(code: string): Error {
  return Object.assign(new Error(code), { code });
}

function raises(code: string): () => never {
  return () => {
    throw sqlError(code);
  };
}

describe("executeCommand", () => {
  it("accepts the command, runs it and commits, in that order", async () => {
    const db = database();
    const run = vi.fn((transaction: string, input: unknown) => {
      db.log.push(`run in ${transaction} with ${JSON.stringify(input)}`);
      return Promise.resolve();
    });
    db.accept.mockImplementation((transaction) => {
      db.log.push(`accept in ${transaction}`);
      return Promise.resolve(true);
    });
    expect(await execute(db, run)).toEqual(ACCEPTED);
    expect(db.log).toEqual([
      "begin",
      "accept in tx",
      'run in tx with {"id":"7"}',
      "commit",
    ]);
    expect(db.accept.mock.calls).toEqual([
      ["tx", JSON.stringify(REQUEST), "user-1"],
    ]);
  });

  it("answers a command it already executed without running it", async () => {
    const db = database(() => false);
    const run = vi.fn(() => Promise.resolve());
    expect(await execute(db, run)).toEqual(ACCEPTED);
    expect(run).not.toHaveBeenCalled();
    expect(db.log).toEqual(["begin", "commit"]);
  });

  it("rolls a rejected command back and answers its code and message", async () => {
    const db = database();
    const answer = await execute(db, () =>
      Promise.reject(
        new CommandRejected("already_closed", "issue 7 is closed"),
      ),
    );
    expect(answer).toEqual({
      protocol: 1,
      mutationId: MUTATION,
      outcome: "rejected",
      code: "already_closed",
      message: "issue 7 is closed",
    });
    expect(db.log).toEqual(["begin", "rollback"]);
  });

  it("rolls back and throws what a command throws", async () => {
    const db = database();
    const failure = new Error("the command's own");
    await expect(execute(db, () => Promise.reject(failure))).rejects.toBe(
      failure,
    );
    expect(db.log).toEqual(["begin", "rollback"]);
  });

  it.each([
    ["CQ003", { outcome: "stale" }],
    [
      "CQ001",
      {
        outcome: "rejected",
        code: "calque_mutation_mismatch",
        message: "the mutation id belongs to another request",
      },
    ],
    ...["22023", "22P02", "22P05"].map(
      (code) =>
        [
          code,
          {
            outcome: "rejected",
            code: "calque_invalid_request",
            message:
              "the request is not a command, or jsonb cannot hold its input",
          },
        ] as const,
    ),
  ] as const)(
    "answers %s from accept, and throws it from the command",
    async (code, outcome) => {
      const db = database(raises(code));
      const run = vi.fn(() => Promise.resolve());
      expect(await execute(db, run)).toEqual({
        protocol: 1,
        mutationId: MUTATION,
        ...outcome,
      });
      expect(run).not.toHaveBeenCalled();
      expect(db.log).toEqual(["begin", "rollback"]);

      const failure = sqlError(code);
      await expect(
        execute(database(), () => Promise.reject(failure)),
      ).rejects.toBe(failure);
    },
  );

  it.each(["CQ002", "08006", "57014"])(
    "throws %s from accept",
    async (code) => {
      await expect(execute(database(raises(code)))).rejects.toThrow(code);
    },
  );

  it.each(["3F000", "42883", "42501"])(
    "names --command-role when accept raises %s",
    async (code) => {
      await expect(execute(database(raises(code)))).rejects.toThrow(
        /--command-role/u,
      );
      await expect(
        execute(database(), () => Promise.reject(sqlError(code))),
      ).rejects.toThrow(code);
    },
  );

  it.each(["40001", "40P01"])(
    "asks for the command again after %s, at any step",
    async (code) => {
      const retry = { protocol: 1, mutationId: MUTATION, outcome: "retry" };
      expect(await execute(database(raises(code)))).toEqual(retry);
      const failures = [
        sqlError(code),
        new Error("wrapped", { cause: sqlError(code) }),
        Object.assign(new Error("raw query"), {
          code: "P2010",
          meta: { code },
        }),
      ];
      for (const failure of failures)
        expect(
          await execute(database(), () => Promise.reject(failure)),
        ).toEqual(retry);
      expect(
        await execute({
          accept: () => Promise.resolve(true),
          transaction: async (work) => {
            await work("tx");
            throw sqlError(code);
          },
        }),
      ).toEqual(retry);
    },
  );

  it("throws a commit whose outcome is unknown", async () => {
    const db = {
      accept: () => Promise.resolve(true),
      transaction: async (work: (transaction: string) => Promise<void>) => {
        await work("tx");
        throw sqlError("08006");
      },
    };
    await expect(execute(db)).rejects.toThrow("08006");
  });

  it.each(["issue.open", "constructor", "__proto__", "toString", 7, undefined])(
    "rejects the unknown command %s without a transaction",
    async (command) => {
      const db = database();
      expect(
        await execute(db, undefined, { ...REQUEST, command }),
      ).toMatchObject({ outcome: "rejected", code: "calque_unknown_command" });
      expect(db.log).toEqual([]);
    },
  );

  it.each([undefined, null, "text", {}, { mutationId: 7 }])(
    "throws a request it cannot answer: %j",
    async (request) => {
      const db = database();
      await expect(execute(db, undefined, request ?? null)).rejects.toThrow(
        TypeError,
      );
      expect(db.log).toEqual([]);
    },
  );

  it("takes no transaction without a principal", async () => {
    const db = database();
    for (const principal of ["", undefined, 7])
      await expect(
        executeCommand(REQUEST, {
          principal: principal as string,
          transaction: db.transaction,
          accept: db.accept,
          commands: { "issue.close": () => Promise.resolve() },
        }),
      ).rejects.toThrow(TypeError);
    expect(db.log).toEqual([]);
  });

  it("refuses an accept that returns the statement's rows", async () => {
    const db = database();
    const run = vi.fn(() => Promise.resolve());
    const rows = (() =>
      Promise.resolve([{ accept: false }])) as unknown as typeof db.accept;
    await expect(
      execute({ transaction: db.transaction, accept: rows }, run),
    ).rejects.toThrow(/must return the boolean/u);
    expect(run).not.toHaveBeenCalled();
    expect(db.log).toEqual(["begin", "rollback"]);
  });

  it("answers from the attempt a retrying transaction committed", async () => {
    const db = database();
    let attempts = 0;
    const answer = await execute(
      {
        accept: db.accept,
        transaction: async (work) => {
          await expect(work("first")).rejects.toThrow("not yet");
          await work("second");
        },
      },
      () =>
        (attempts += 1) === 1
          ? Promise.reject(new CommandRejected("not_yet", "not yet"))
          : Promise.resolve(),
    );
    expect(answer).toEqual(ACCEPTED);
  });

  it("throws when the transaction resolved without the command", async () => {
    const accept = () => Promise.resolve(true);
    await expect(
      execute({ accept, transaction: () => Promise.resolve() }),
    ).rejects.toThrow(/before the command had run/u);
    await expect(
      execute(
        { accept, transaction: (work) => work("tx").catch(() => undefined) },
        () => Promise.reject(new CommandRejected("refused", "refused")),
      ),
    ).rejects.toThrow(/before the command had run/u);
  });
});
