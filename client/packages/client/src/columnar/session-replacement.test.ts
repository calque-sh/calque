import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { stubBrowserFeatures } from "../browser.fixture.js";
import {
  type FakeWorker,
  makeRebuildableClient,
  planAt,
  renderTwoCollections,
  settled,
  until,
  type Frame,
} from "./session.fixture.js";

const gap = { error: "cursor outside retention", code: "RESNAPSHOT_REQUIRED" };
const epochs = [
  { cursor: "cursor-p", marker: "old", change: gap },
  { cursor: "cursor-q", marker: "new", change: { cursor: "cursor-q" } },
  { cursor: "cursor-r", marker: "last", change: { cursor: "cursor-r" } },
] as const;

/** Leave the replacement at its live fence with the first private read pending. */
async function replacing(
  options: Parameters<typeof makeRebuildableClient>[2] = {},
) {
  const harness = makeRebuildableClient(epochs, undefined, {
    ...options,
    artifact(index) {
      if (index === 1) {
        const worker = harness.workers[index];
        if (!worker) throw new Error("replacement worker missing");
        worker.holdQueries = true;
      }
    },
  });
  const { client, poll, workers } = harness;
  expect(await settled(client)).toEqual({ state: "ready" });
  const events = client.db.events.query().subscribe();
  const issues = client.db.issues.query().subscribe();
  const snapshots = () => {
    const a = events.getSnapshot();
    const b = issues.getSnapshot();
    return [
      a.status === "ready" ? a.result[0]?.level : a.status,
      b.status === "ready" ? b.result[0]?.title : b.status,
    ];
  };
  const observations: ReturnType<typeof snapshots>[] = [];
  const observe = () => observations.push(snapshots());
  events.subscribe(observe);
  issues.subscribe(observe);
  await Promise.all([events.promise, issues.promise]);
  expect(snapshots()).toEqual(["old", "old"]);
  observations.length = 0;
  client.subscribe(() => {
    if (client.status.state === "ready") observe();
  });
  await until(() => poll.open > 0, "the first change poll");
  poll.answer();
  await until(() => workers[1]?.held.length === 1, "the private frame");
  const standby = workers[1];
  if (!standby) throw new Error("replacement missing");
  return { ...harness, standby, snapshots, observations };
}

function release(worker: FakeWorker) {
  worker.holdQueries = false;
  worker.releaseHeld();
}

describe("replacing a working set", () => {
  beforeEach(() => stubBrowserFeatures());
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("serves only the last snapshot until both views and the replacement are ready", async () => {
    const { client, workers, standby, snapshots, observations } =
      await replacing();
    expect(client.status).toEqual({
      state: "initializing",
      servingSnapshot: true,
    });
    expect(workers[0]?.terminated).toBe(false);
    expect(standby.requests.find((r) => r.type === "open")).toMatchObject({
      capacity: { residentBytes: 16 * 1024 * 1024 },
    });
    expect(await client.db.issues.slice(0, 1)).toEqual([
      { id: 3n, title: "old" },
    ]);
    const writing = client.db.events.update({ id: 1n }, { level: "pending" });
    expect(snapshots()).toEqual(["old", "old"]);
    expect(observations).toEqual([]);
    release(standby);
    expect(await settled(client)).toEqual({ state: "ready" });
    expect(observations.slice(0, 3)).toEqual(Array(3).fill(["new", "new"]));
    await writing;
    expect(workers[0]?.requests.some((r) => r.type === "mutate")).toBe(false);
    expect(workers[0]?.terminated).toBe(true);
    expect(standby.requests.some((r) => r.type === "mutate")).toBe(true);
    await client.close();
  });

  it.each(["budget", "scope"])(
    "parks reads when the %s disallows overlap",
    async (reason) => {
      const { client, standby, predecessorClosedAtOpen } = await replacing(
        reason === "budget"
          ? { memoryBudgetBytes: 32 * 1024 * 1024 - 1 }
          : {
              bootstrap(index) {
                if (index !== 1) return;
                const plan = planAt("cursor-q");
                (plan.authorization as Record<string, unknown>).scopeHash =
                  `sha256:${"f".repeat(64)}`;
                return Response.json(plan);
              },
            },
      );
      expect(predecessorClosedAtOpen).toEqual([undefined, true]);
      expect(client.status).toEqual({ state: "initializing" });
      const read = client.db.issues.slice(0, 1);
      release(standby);
      expect(await read).toEqual([{ id: 3n, title: "new" }]);
      await client.close();
    },
  );

  it("reads again when the private stream moves past the pending frame", async () => {
    const { client, standby, poll, observations } = await replacing();
    standby.holdCompletedFrames = true;
    await until(() => poll.open > 0, "the private change poll");
    poll.answer();
    await until(() => standby.generation === 2, "the private publication");
    standby.releaseHeld();
    await until(() => standby.held.length === 1, "a fresh frame");
    expect(observations).toEqual([]);
    release(standby);
    expect(await settled(client)).toEqual({ state: "ready" });
    await client.close();
  });

  it("includes a new listener that joins during preparation", async () => {
    const { client, standby, observations } = await replacing();
    const extra = client.db.events.query().orderBy("id").subscribe();
    extra.subscribe(() => undefined);
    await extra.promise;
    standby.releaseHeld();
    await until(
      () => standby.held.length === 1,
      "a frame including the new view",
    );
    expect(observations).toEqual([]);
    release(standby);
    expect(await settled(client)).toEqual({ state: "ready" });
    expect(extra.getSnapshot()).toMatchObject({
      status: "ready",
      result: [{ level: "new" }, { level: "new" }],
    });
    await client.close();
  });

  it("keeps the previous snapshots when a private read fails", async () => {
    const { client, standby, observations, snapshots } = await replacing();
    standby.frameError = { name: "Error", message: "worker lost" };
    release(standby);
    expect(await settled(client)).toMatchObject({ state: "error" });
    expect(snapshots()).toEqual(["old", "old"]);
    expect(observations).toEqual([]);
    expect(standby.terminated).toBe(true);
    await client.close();
  });

  it("stops serving the previous grant if it expires before publication", async () => {
    let now = Date.now();
    vi.spyOn(Date, "now").mockImplementation(() => now);
    const { client, standby, workers } = await replacing({
      bootstrap(index) {
        if (index !== 0) return;
        return Response.json({
          ...planAt("cursor-p"),
          expiresAt: new Date(now + 100).toISOString(),
        });
      },
    });
    expect(client.status).toEqual({
      state: "initializing",
      servingSnapshot: true,
    });
    now += 101;
    const read = client.db.issues.slice(0, 1);
    await until(
      () => workers[0]?.terminated === true,
      "the previous grant to expire",
    );
    expect(client.status).toEqual({ state: "initializing" });
    release(standby);
    expect(await read).toEqual([{ id: 3n, title: "new" }]);
    await client.close();
  });

  it("abandons a blocked replacement immediately if its stream is revoked", async () => {
    const { client, standby, poll, workers, observations } = await replacing();
    standby.changeOutcome = { code: "AUTHORIZATION_REVOKED", error: "revoked" };
    await until(() => poll.open > 0, "the private change poll");
    poll.answer();
    await until(() => workers.length === 3, "the next authorized plan");
    expect(standby.terminated).toBe(true);
    expect(workers[0]?.terminated).toBe(true);
    expect(observations[0]).toEqual(["loading", "loading"]);
    release(standby);
    expect(await settled(client)).toEqual({ state: "ready" });
    expect(observations.flat()).not.toContain("new");
    await client.close();
  });

  it("never publishes the private answer after reset", async () => {
    const { client, standby, workers, snapshots, observations } =
      await replacing();
    const reset = client.reset();
    expect(snapshots()).toEqual(["loading", "loading"]);
    await reset;
    expect(snapshots()).toEqual(["last", "last"]);
    release(standby);
    expect(workers.map((worker) => worker.terminated)).toEqual([
      true,
      true,
      false,
    ]);
    expect(observations.flat()).not.toContain("new");
    await client.close();
  });

  it("cancels a parked refresh without waiting for the replacement", async () => {
    const { client, standby } = await replacing();
    const controller = new AbortController();
    const refresh = client.refresh(controller.signal);
    controller.abort();
    await expect(refresh).rejects.toMatchObject({ code: "CANCELLED" });
    expect(standby.held).toHaveLength(1);
    release(standby);
    await client.close();
  });

  it("clears every snapshot before the first revocation callback", async () => {
    const { client, poll } = makeRebuildableClient([
      {
        cursor: "cursor-p",
        marker: "old",
        change: { error: "revoked", code: "AUTHORIZATION_REVOKED" },
      },
      epochs[1],
    ]);
    const seen: Frame[] = [];
    const views = renderTwoCollections(client, [], seen);
    await views.firstRead;
    seen.length = 0;
    await until(() => poll.open > 0, "the first change poll");
    poll.answer();
    await until(() => seen.length > 0, "the first revoked view");
    expect(seen[0]).toEqual({ events: "loading", issues: "loading" });
    views.stop();
    await client.close();
  });
});
