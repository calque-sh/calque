import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { stubBrowserFeatures } from "../browser.fixture.js";
import { eq } from "../facade/predicates.js";
import { UNLISTENED_GRACE_MS } from "./query-subscription.js";
import {
  makePublishingClient,
  settled,
  until,
  type WorkerRequest,
} from "./session.fixture.js";

/**
 * A page whose animation frames run only when the test paints, or that is
 * hidden, where the browser runs none.
 */
function stubPage({ hidden = false }: { hidden?: boolean } = {}) {
  const frames: FrameRequestCallback[] = [];
  vi.stubGlobal("document", {
    visibilityState: hidden ? "hidden" : "visible",
    addEventListener: () => undefined,
    removeEventListener: () => undefined,
  });
  vi.stubGlobal("requestAnimationFrame", (callback: FrameRequestCallback) =>
    frames.push(callback),
  );
  return {
    get pending() {
      return frames.length;
    },
    async paint() {
      for (const frame of frames.splice(0)) frame(performance.now());
      await turn();
    },
    /** Runs only the oldest animation frame callback. */
    async paintFirst() {
      frames.shift()?.(performance.now());
      await turn();
    },
  };
}

/** Lets every timer and message already queued run. */
async function turn() {
  await new Promise((resolve) => setTimeout(resolve, 0));
  await new Promise((resolve) => setTimeout(resolve, 0));
}

/**
 * A page that listens to one query, over the events unless `listen` says
 * the issues, and keeps an events query.
 */
async function keptPage({
  listen = "events",
  hidden = false,
}: { listen?: string; hidden?: boolean } = {}) {
  const page = stubPage({ hidden });
  const made = makePublishingClient();
  const { client, worker } = made;
  const listened =
    listen === "events"
      ? client.db.events.query().where(eq("level", "error")).subscribe()
      : client.db.issues.query().subscribe();
  listened.subscribe(() => undefined);
  const counted = client.db.events.query().where(eq("level", "warn"));
  const kept = counted.subscribe();
  const stopKeeping = kept.keep();
  expect(await settled(client)).toEqual({ state: "ready" });
  await listened.promise;
  const frames = () =>
    worker.requests.filter(
      (request): request is WorkerRequest => request.type === "frame",
    );
  const members = (frame: WorkerRequest | undefined) =>
    (frame?.members as unknown[] | undefined)?.length;
  return {
    ...made,
    page,
    listened,
    counted,
    kept,
    stopKeeping,
    frames,
    members,
  };
}

describe("kept queries", () => {
  beforeEach(() => {
    stubBrowserFeatures();
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  it("reads a kept query after the page's first frame has painted, never in it", async () => {
    const { client, page, kept, frames, members } = await keptPage();
    expect(frames()).toHaveLength(1);
    expect(members(frames()[0])).toBe(1);
    expect(kept.getSnapshot()).toEqual({ status: "loading" });
    await page.paint();
    await until(
      () => kept.getSnapshot().status === "ready",
      "the kept query's read",
    );
    expect(frames()).toHaveLength(2);
    expect(members(frames()[1])).toBe(1);
    await client.close();
  });

  it("re-reads a kept query only once the frame painting a change has painted, and hides it until then", async () => {
    const { client, page, publish, listened, kept, frames, members } =
      await keptPage();
    await page.paint();
    await until(() => kept.getSnapshot().status === "ready", "the first read");
    const before = frames().length;
    await publish();
    await listened.promise;
    expect(frames()).toHaveLength(before + 1);
    expect(members(frames().at(-1))).toBe(1);
    // The page now shows a state the kept rows are not those of.
    expect(kept.getSnapshot()).toEqual({ status: "loading" });
    await page.paint();
    await until(() => kept.getSnapshot().status === "ready", "the re-read");
    expect(frames()).toHaveLength(before + 2);
    await client.close();
  });

  it("keeps a kept query's rows when a change moved none of the columns it reads", async () => {
    const { client, page, publish, worker, listened, kept, frames } =
      await keptPage();
    await page.paint();
    await until(() => kept.getSnapshot().status === "ready", "the first read");
    const [rows, listenedRows] = [kept.getSnapshot(), listened.getSnapshot()];
    worker.rowsUnmoved = true;
    const before = frames().length;
    await publish();
    await listened.promise;
    await page.paint();
    await until(() => frames().length === before + 2, "the kept read");
    await turn();
    expect(kept.getSnapshot()).toBe(rows);
    expect(listened.getSnapshot()).toBe(listenedRows);
    await client.close();
  });

  it("hands a component that subscribes a current kept query its rows without a read", async () => {
    const { client, page, kept, frames } = await keptPage();
    await page.paint();
    await until(() => kept.getSnapshot().status === "ready", "the first read");
    const before = frames().length;
    const shown = kept.getSnapshot();
    const notified = vi.fn();
    const stop = kept.subscribe(notified);
    for (let turn = 0; turn < 20; turn += 1) await Promise.resolve();
    expect(frames()).toHaveLength(before);
    expect(kept.getSnapshot()).toBe(shown);
    expect(notified).not.toHaveBeenCalled();
    stop();
    await client.close();
  });

  it("reads a lagging kept query in the page's frame once a component subscribes it", async () => {
    const { client, page, publish, listened, kept, frames, members } =
      await keptPage();
    await page.paint();
    await until(() => kept.getSnapshot().status === "ready", "the first read");
    await publish();
    await listened.promise;
    expect(kept.getSnapshot()).toEqual({ status: "loading" });
    const before = frames().length;
    const notified = vi.fn();
    const stop = kept.subscribe(notified);
    await until(() => notified.mock.calls.length > 0, "the page's frame");
    expect(frames()).toHaveLength(before + 1);
    expect(members(frames().at(-1))).toBe(2);
    expect(kept.getSnapshot().status).toBe("ready");
    stop();
    await client.close();
  });

  it("reads a kept query hidden from the page in the page's frame for whoever awaits it", async () => {
    const { client, page, publish, listened, kept, frames, members } =
      await keptPage();
    await page.paint();
    await until(() => kept.getSnapshot().status === "ready", "the first read");
    await publish();
    await listened.promise;
    expect(kept.getSnapshot()).toEqual({ status: "loading" });
    const before = frames().length;
    await kept.promise;
    expect(kept.getSnapshot().status).toBe("ready");
    expect(frames()).toHaveLength(before + 1);
    expect(members(frames().at(-1))).toBe(2);
    await client.close();
  });

  it("keeps a kept query past the grace period and reads it no more once the keep ends", async () => {
    const {
      client,
      page,
      publish,
      listened,
      counted,
      kept,
      stopKeeping,
      frames,
    } = await keptPage();
    await page.paint();
    await until(() => kept.getSnapshot().status === "ready", "the first read");
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    // Handing it out again starts no grace period that would release it.
    expect(counted.subscribe()).toBe(kept);
    vi.advanceTimersByTime(UNLISTENED_GRACE_MS * 2);
    vi.useRealTimers();
    let before = frames().length;
    await publish();
    await listened.promise;
    await page.paint();
    await until(() => frames().length === before + 2, "the kept re-read");
    stopKeeping();
    before = frames().length;
    await publish();
    await listened.promise;
    await page.paint();
    expect(frames()).toHaveLength(before + 1);
    await client.close();
  });

  it("reads a kept query that comes due while a frame is in the worker once that frame has painted", async () => {
    const { client, page, publish, worker, listened, kept, frames, members } =
      await keptPage();
    worker.holdQueriesFor = "events";
    await publish();
    await until(() => worker.held.length === 1, "the page's frame");
    await page.paint();
    expect(frames()).toHaveLength(2);
    worker.holdQueriesFor = undefined;
    worker.releaseHeld();
    await listened.promise;
    await turn();
    expect(frames()).toHaveLength(2);
    await page.paint();
    await until(() => kept.getSnapshot().status === "ready", "the kept read");
    expect(frames()).toHaveLength(3);
    expect(members(frames()[2])).toBe(1);
    await client.close();
  });

  it("reads a kept query read past the page's state in the frame a component that subscribes it asks for", async () => {
    const { client, page, publish, worker, listened, kept, frames, members } =
      await keptPage();
    await page.paint();
    await until(() => kept.getSnapshot().status === "ready", "the first read");
    await publish();
    await listened.promise;
    // The worker answers the kept read past the state the page shows, as it
    // does when a change reaches it before its publication reaches the page.
    worker.generation += 1;
    let before = frames().length;
    await page.paint();
    await until(() => frames().length === before + 1, "the kept read");
    await turn();
    expect(kept.getSnapshot()).toEqual({ status: "loading" });
    before = frames().length;
    const notified = vi.fn();
    const stop = kept.subscribe(notified);
    await until(() => notified.mock.calls.length > 0, "the page's frame");
    expect(frames()).toHaveLength(before + 1);
    expect(members(frames().at(-1))).toBe(2);
    expect(kept.getSnapshot().status).toBe("ready");
    stop();
    await client.close();
  });

  it("hides a kept query read past the state the page shows while the echo of a write it painted is held", async () => {
    const { client, page, publish, poll, worker, listened, kept, frames } =
      await keptPage();
    await page.paint();
    await until(() => kept.getSnapshot().status === "ready", "the first read");
    // A change the page paints, then a write it paints, whose echo waits
    // for the paint after the one the kept read waits for.
    await publish();
    await listened.promise;
    const before = frames().length;
    const { mutationId } = await client.db.events.update(
      { id: 1n },
      { level: "warn" },
    );
    await until(() => frames().length === before + 1, "the write's re-read");
    await until(() => page.pending === 2, "the paint holding the echo");
    await until(
      () =>
        poll.requests.at(-1)?.pendingMutationIds.includes(mutationId) ?? false,
      "the poll naming the write",
    );
    worker.holdQueriesFor = "events";
    await page.paintFirst();
    await until(() => worker.held.length === 1, "the kept read");
    const sent = poll.requests.length;
    poll.answer();
    await until(() => poll.requests.length > sent, "the held echo");
    worker.holdQueriesFor = undefined;
    worker.releaseHeld();
    await turn();
    // The kept rows are the echo's state, which the page does not show yet.
    expect(kept.getSnapshot()).toEqual({ status: "loading" });
    await page.paint();
    await listened.promise;
    await until(
      () => kept.getSnapshot().status === "ready",
      "the page at the echo's state",
    );
    expect(client.mutationStatus(mutationId)?.state).toBe("canonical");
    await client.close();
  });

  it("reads a kept query again when its read ends behind a change that came meanwhile", async () => {
    const { client, page, publish, worker, kept, frames } = await keptPage({
      listen: "issues",
    });
    await page.paint();
    await until(() => kept.getSnapshot().status === "ready", "the first read");
    await publish();
    worker.holdQueriesFor = "events";
    const before = frames().length;
    await page.paint();
    await until(() => worker.held.length === 1, "the kept read");
    await publish();
    // The worker computed the held read before it applied the change.
    const generation = worker.generation;
    worker.generation -= 1;
    worker.holdQueriesFor = undefined;
    worker.releaseHeld();
    worker.generation = generation;
    await turn();
    expect(kept.getSnapshot()).toEqual({ status: "loading" });
    await page.paint();
    await until(() => kept.getSnapshot().status === "ready", "the re-read");
    expect(frames()).toHaveLength(before + 2);
    await client.close();
  });

  it("tries a failed kept read again once the state moves, and not before", async () => {
    const { client, page, publish, worker, listened, kept, frames } =
      await keptPage();
    worker.frameError = { name: "Error", message: "the worker failed" };
    const before = frames().length;
    await page.paint();
    await until(() => frames().length === before + 1, "the failed read");
    for (let paint = 0; paint < 3; paint += 1) await page.paint();
    expect(frames()).toHaveLength(before + 1);
    expect(kept.getSnapshot()).toEqual({ status: "loading" });
    worker.frameError = undefined;
    await publish();
    await listened.promise;
    await page.paint();
    await until(() => kept.getSnapshot().status === "ready", "the retry");
    expect(frames()).toHaveLength(before + 3);
    await client.close();
  });

  it("reads a query kept while its listener's read failed once the listener leaves", async () => {
    const { client, page, worker, frames } = await keptPage();
    await page.paint();
    worker.frameError = { name: "Error", message: "the worker failed" };
    const resource = client.db.events
      .query()
      .where(eq("level", "info"))
      .subscribe();
    const stop = resource.subscribe(() => undefined);
    await until(
      () => resource.getSnapshot().status === "error",
      "the failed read",
    );
    const stopKeeping = resource.keep();
    worker.frameError = undefined;
    const before = frames().length;
    stop();
    await page.paint();
    await until(
      () => resource.getSnapshot().status === "ready",
      "the kept read",
    );
    expect(frames()).toHaveLength(before + 1);
    stopKeeping();
    await client.close();
  });

  it("reads a query kept while its listener's first read was in the worker once the listener leaves", async () => {
    const { client, page, worker, frames } = await keptPage();
    await page.paint();
    worker.holdQueriesFor = "events";
    const resource = client.db.events
      .query()
      .where(eq("level", "info"))
      .subscribe();
    const stop = resource.subscribe(() => undefined);
    await until(() => worker.held.length === 1, "the listener's read");
    const stopKeeping = resource.keep();
    stop();
    worker.holdQueriesFor = undefined;
    worker.releaseHeld();
    await turn();
    const before = frames().length;
    await page.paint();
    await until(
      () => resource.getSnapshot().status === "ready",
      "the kept read",
    );
    expect(frames()).toHaveLength(before + 1);
    stopKeeping();
    await client.close();
  });

  it("drops a kept read's rows when the keep ends while the read is in the worker", async () => {
    const {
      client,
      page,
      publish,
      worker,
      listened,
      kept,
      stopKeeping,
      frames,
    } = await keptPage();
    await page.paint();
    await until(() => kept.getSnapshot().status === "ready", "the first read");
    await publish();
    await listened.promise;
    worker.holdQueriesFor = "events";
    await page.paint();
    await until(() => worker.held.length === 1, "the kept read");
    stopKeeping();
    worker.holdQueriesFor = undefined;
    worker.releaseHeld();
    await turn();
    expect(kept.getSnapshot()).toEqual({ status: "loading" });
    const before = frames().length;
    await publish();
    await listened.promise;
    await page.paint();
    expect(frames()).toHaveLength(before + 1);
    await client.close();
  });

  it("keeps a query twice until both keeps end, each ending once", async () => {
    const { client, page, publish, listened, kept, stopKeeping, frames } =
      await keptPage();
    await page.paint();
    await until(() => kept.getSnapshot().status === "ready", "the first read");
    const stopAgain = kept.keep();
    stopKeeping();
    stopKeeping();
    let before = frames().length;
    await publish();
    await listened.promise;
    await page.paint();
    await until(() => frames().length === before + 2, "the kept re-read");
    stopAgain();
    stopAgain();
    before = frames().length;
    await publish();
    await listened.promise;
    await page.paint();
    expect(frames()).toHaveLength(before + 1);
    await client.close();
  });

  it("reads nothing more once the client closes while a kept read is due", async () => {
    const { client, page, publish, listened, kept, stopKeeping, frames } =
      await keptPage();
    await page.paint();
    await until(() => kept.getSnapshot().status === "ready", "the first read");
    await publish();
    await listened.promise;
    expect(page.pending).toBeGreaterThan(0);
    const before = frames().length;
    await client.close();
    await page.paint();
    expect(frames()).toHaveLength(before);
    expect(kept.getSnapshot()).toMatchObject({
      status: "error",
      error: { code: "CLOSED" },
    });
    stopKeeping();
    kept.keep();
    expect(page.pending).toBe(0);
    expect(kept.getSnapshot()).toMatchObject({
      status: "error",
      error: { code: "CLOSED" },
    });
    expect(frames()).toHaveLength(before);
  });

  it("reads a kept query on a timer in a hidden page, where no frame paints", async () => {
    const { client, page, publish, listened, kept, frames, members } =
      await keptPage({ hidden: true });
    await until(() => kept.getSnapshot().status === "ready", "the first read");
    const before = frames().length;
    await publish();
    await listened.promise;
    await until(() => kept.getSnapshot().status === "ready", "the re-read");
    expect(frames()).toHaveLength(before + 2);
    expect(members(frames().at(-1))).toBe(1);
    expect(page.pending).toBe(0);
    await client.close();
  });
});
