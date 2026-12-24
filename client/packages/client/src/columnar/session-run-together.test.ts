import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { stubBrowserFeatures } from "../browser.fixture.js";
import { gt } from "../facade/predicates.js";
import { makeClient, settled } from "./session.fixture.js";

describe("runTogether", () => {
  beforeEach(() => {
    stubBrowserFeatures();
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  const ready = async () => {
    const made = makeClient();
    expect(await settled(made.client)).toEqual({ state: "ready" });
    return made;
  };

  it("reads every query in one frame the page does not paint", async () => {
    const { client, worker } = await ready();
    worker.queryAnswers.set("issues", {
      columns: ["id", "title"],
      rows: [
        [7n, "First"],
        [8n, null],
      ],
    });
    const { events, issues } = client.db;
    const [loud, titled] = await client.runTogether(
      [events.query().where(gt("id", 0n)), issues.query()],
      { maxRows: 7 },
    );
    // The rows keep the type each query gives them.
    const level: string | undefined = loud[0]?.level;
    const titles: readonly (string | null)[] = titled.map((row) => row.title);
    expect(level).toBe("error");
    expect(titles).toEqual(["First", null]);
    expect(loud).toEqual([{ id: 1n, level: "error" }]);
    expect(worker.requests.filter(({ type }) => type === "query")).toEqual([]);
    expect(worker.requests.filter(({ type }) => type === "frame")).toEqual([
      expect.objectContaining({
        unpainted: true,
        members: [
          expect.objectContaining({ type: "query", options: { maxRows: 7 } }),
          expect.objectContaining({ type: "query", options: { maxRows: 7 } }),
        ],
      }),
    ]);
    await client.close();
  });

  it("rejects with the error of a query that fails", async () => {
    const { client, worker } = await ready();
    worker.queryError = { name: "Error", message: "the engine refused" };
    await expect(
      client.runTogether([client.db.events.query()]),
    ).rejects.toThrow("the engine refused");
    await client.close();
  });

  it("refuses what is not a query of its own client", async () => {
    const { client, worker } = await ready();
    const other = (await ready()).client;
    for (const [queries, message] of [
      [client.db.events.query(), "needs an array of queries"],
      [[{ run: async () => [] }], "takes queries built from db"],
      [
        [client.db.events.query(), other.db.events.query()],
        "takes queries of its own client",
      ],
    ] as const)
      await expect(client.runTogether(queries as never)).rejects.toThrow(
        message,
      );
    await expect(
      client.runTogether([client.db.events.query()], { maxRows: 0 }),
    ).rejects.toThrow(TypeError);
    expect(worker.requests.some(({ type }) => type === "frame")).toBe(false);
    await expect(client.runTogether([])).resolves.toEqual([]);
    await Promise.all([client.close(), other.close()]);
  });
});
