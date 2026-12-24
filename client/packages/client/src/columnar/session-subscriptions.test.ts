import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { stubBrowserFeatures } from "../browser.fixture.js";
import { eq } from "../facade/predicates.js";
import {
  RELEASED_SUBSCRIPTIONS,
  UNLISTENED_GRACE_MS as GRACE_MS,
} from "./query-subscription.js";
import {
  makeClient,
  makePublishingClient,
  makeRebuildableClient,
  settled,
  until,
} from "./session.fixture.js";

describe("subscriptions no component listens to", () => {
  beforeEach(() => {
    stubBrowserFeatures();
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  it("keeps only the newest released resources of renders React discarded", async () => {
    const { client } = makeClient();
    expect(await settled(client)).toEqual({ state: "ready" });
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    const discarded = [];
    for (let keystroke = 0; keystroke < 50; keystroke += 1) {
      const query = client.db.events
        .query()
        .where(eq("level", `k${keystroke}`));
      const resource = query.subscribe();
      await resource.promise;
      discarded.push({ query, resource });
    }
    vi.advanceTimersByTime(GRACE_MS);
    const forgotten = discarded.length - RELEASED_SUBSCRIPTIONS;
    for (const { query, resource } of discarded.slice(0, forgotten))
      expect(query.subscribe()).not.toBe(resource);
    for (const { query, resource } of discarded.slice(forgotten))
      expect(query.subscribe()).toBe(resource);
    vi.useRealTimers();
    await client.close();
  });

  it("gives a released resource back with its rows and reads again only once they are stale", async () => {
    const { client, worker } = makeClient();
    expect(await settled(client)).toEqual({ state: "ready" });
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    const query = client.db.events.query().where(eq("level", "error"));
    const resource = query.subscribe();
    await resource.promise;
    const reads = () =>
      worker.requests.filter(({ type }) => type === "frame").length;
    const first = reads();
    vi.advanceTimersByTime(GRACE_MS * 2);
    expect(query.subscribe()).toBe(resource);
    expect(resource.getSnapshot()).toMatchObject({ status: "ready" });
    const stop = resource.subscribe(() => undefined);
    for (let turn = 0; turn < 20; turn += 1) await Promise.resolve();
    expect(reads()).toBe(first);
    stop();
    vi.useRealTimers();
    await client.close();
  });

  it("reads a released resource again when a publication moved its rows meanwhile", async () => {
    const { client, worker, publish } = makePublishingClient();
    expect(await settled(client)).toEqual({ state: "ready" });
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    const query = client.db.events.query().where(eq("level", "error"));
    const resource = query.subscribe();
    await resource.promise;
    vi.advanceTimersByTime(GRACE_MS * 2);
    vi.useRealTimers();
    const reads = () =>
      worker.requests.filter(({ type }) => type === "frame").length;
    const first = reads();
    await publish();
    expect(reads()).toBe(first);
    expect(resource.getSnapshot()).toEqual({ status: "loading" });
    expect(query.subscribe()).toBe(resource);
    const stop = resource.subscribe(() => undefined);
    expect(resource.getSnapshot()).toEqual({ status: "loading" });
    await until(() => reads() === first + 1, "the read of the stale rows");
    await resource.promise;
    expect(resource.getSnapshot().status).toBe("ready");
    stop();
    await client.close();
  });

  it("hides an idle query when a second view of the same row changes", async () => {
    const { client, worker, publish } = makePublishingClient();
    expect(await settled(client)).toEqual({ state: "ready" });
    const query = client.db.events.query();
    const idle = query.subscribe();
    const other = client.db.events.query().where(eq("id", 1n)).subscribe();
    const stop = other.subscribe(() => undefined);
    await Promise.all([idle.promise, other.promise]);
    worker.queryRows = [[1n, "warn"]];
    await publish();
    await other.promise;
    expect(other.getSnapshot()).toMatchObject({ result: [{ level: "warn" }] });
    expect(query.subscribe().getSnapshot()).toEqual({ status: "loading" });
    await idle.promise;
    expect(idle.getSnapshot()).toEqual(other.getSnapshot());
    stop();
    await client.close();
  });

  it("never shows two versions of a row when a listener joins a frame in flight", async () => {
    const { client, worker, publish } = makePublishingClient();
    expect(await settled(client)).toEqual({ state: "ready" });
    const idle = client.db.events.query().subscribe();
    const other = client.db.events.query().where(eq("id", 1n)).subscribe();
    const frames: [unknown, unknown][] = [];
    const stop = other.subscribe(() => {
      if (idle.getSnapshot().status === "ready")
        frames.push([other.getSnapshot(), idle.getSnapshot()]);
    });
    await Promise.all([idle.promise, other.promise]);
    worker.holdQueries = true;
    worker.queryRows = [[1n, "warn"]];
    await publish();
    await until(() => worker.held.length === 1, "the page's frame");
    const leave = idle.subscribe(() => undefined);
    worker.holdQueries = false;
    worker.releaseHeld();
    await Promise.all([idle.promise, other.promise]);
    expect(other.getSnapshot()).toMatchObject({ result: [{ level: "warn" }] });
    expect(idle.getSnapshot()).toEqual(other.getSnapshot());
    expect(frames.at(-1)).toEqual([other.getSnapshot(), idle.getSnapshot()]);
    for (const [left, right] of frames) expect(left).toEqual(right);
    leave();
    stop();
    await client.close();
  });

  it("reads the rows of a component that mounts while a frame answers that they have not moved", async () => {
    const { client, worker, publish } = makePublishingClient();
    expect(await settled(client)).toEqual({ state: "ready" });
    const idle = client.db.events.query().subscribe();
    const other = client.db.events.query().where(eq("id", 1n)).subscribe();
    const stop = other.subscribe(() => undefined);
    await Promise.all([idle.promise, other.promise]);
    const rows = idle.getSnapshot();
    worker.rowsUnmoved = true;
    await publish();
    await other.promise;
    worker.holdQueries = true;
    const awaited = idle.promise;
    await until(() => worker.held.length === 1, "the awaited read");
    const leave = idle.subscribe(() => undefined);
    expect(idle.getSnapshot()).toEqual({ status: "loading" });
    worker.holdQueries = false;
    worker.releaseHeld();
    await awaited;
    expect(idle.getSnapshot()).toEqual(rows);
    leave();
    stop();
    await client.close();
  });

  it("does not reuse an evicted resource across mounts with equal generation numbers", async () => {
    const { client } = makeRebuildableClient([
      { cursor: "cursor-p", marker: "before", change: { cursor: "cursor-p" } },
      { cursor: "cursor-q", marker: "after", change: { cursor: "cursor-q" } },
    ]);
    expect(await settled(client)).toEqual({ state: "ready" });
    const old = client.db.events.query().subscribe();
    const leave = old.subscribe(() => undefined);
    await old.promise;
    leave();
    for (let i = 0; i < RELEASED_SUBSCRIPTIONS; i++) {
      const resource = client.db.events
        .query()
        .where(eq("level", String(i)))
        .subscribe();
      const stop = resource.subscribe(() => undefined);
      await resource.promise;
      stop();
    }
    await client.reset();
    expect(old.getSnapshot()).toEqual({ status: "loading" });
    const stop = old.subscribe(() => undefined);
    await old.promise;
    expect(old.getSnapshot()).toMatchObject({
      result: [{ level: "after" }, { level: "after" }],
    });
    stop();
    await client.close();
  });

  it("serves a component that commits after the promise settled without a second read", async () => {
    const { client, worker } = makeClient();
    expect(await settled(client)).toEqual({ state: "ready" });
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    const query = client.db.events.query().where(eq("level", "error"));
    const resource = query.subscribe();
    await resource.promise;
    const reads = worker.requests.filter(({ type }) => type === "frame").length;
    vi.advanceTimersByTime(GRACE_MS - 1);
    expect(query.subscribe()).toBe(resource);
    const stop = resource.subscribe(() => undefined);
    vi.advanceTimersByTime(GRACE_MS * 2);
    expect(query.subscribe()).toBe(resource);
    expect(resource.getSnapshot()).toMatchObject({ status: "ready" });
    for (let turn = 0; turn < 20; turn += 1) await Promise.resolve();
    expect(worker.requests.filter(({ type }) => type === "frame")).toHaveLength(
      reads,
    );
    stop();
    vi.useRealTimers();
    await client.close();
  });

  it("keeps a resource that renders keep asking for, and one whose read is in flight", async () => {
    const { client, worker } = makeClient();
    expect(await settled(client)).toEqual({ state: "ready" });
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    const retried = client.db.events.query().where(eq("level", "retried"));
    const first = retried.subscribe();
    await first.promise;
    for (let render = 0; render < 3; render += 1) {
      vi.advanceTimersByTime(GRACE_MS - 1);
      expect(retried.subscribe()).toBe(first);
    }
    worker.holdQueries = true;
    const slow = client.db.events.query().where(eq("level", "slow"));
    const reading = slow.subscribe();
    const read = reading.promise;
    vi.advanceTimersByTime(GRACE_MS * 2);
    expect(slow.subscribe()).toBe(reading);
    worker.holdQueries = false;
    worker.releaseHeld();
    await read;
    expect(slow.subscribe()).toBe(reading);
    vi.useRealTimers();
    await client.close();
  });
});
