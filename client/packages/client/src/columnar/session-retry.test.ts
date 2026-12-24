import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { eq } from "../facade/predicates.js";
import {
  controllableLongPoll,
  makeAttemptedClient,
  FakeRowStore,
  makeClient,
  makeRebuildableClient,
  plan,
  planAt,
  settled,
  until,
} from "./session.fixture.js";
import { stubBrowserFeatures } from "../browser.fixture.js";

/** The bootstrap's answer while the artifact it would plan is being published. */
function preparing(
  retryAfterSeconds: number,
  code = "ARTIFACT_PREPARING",
): Response {
  return new Response(
    JSON.stringify({
      code,
      message:
        "this authorization generation's artifact is still being published",
      resnapshotRequired: false,
    }),
    {
      status: 503,
      headers: {
        "content-type": "application/json",
        "retry-after": String(retryAfterSeconds),
      },
    },
  );
}

/** The bootstrap's answer while the server re-establishes its replication session. */
function retryable(): Response {
  return new Response(
    JSON.stringify({
      code: "INTERNAL_RETRYABLE",
      message: "bootstrap planning is temporarily unavailable",
      resnapshotRequired: false,
    }),
    { status: 503, headers: { "content-type": "application/json" } },
  );
}

/** Lets `ms` of fake time pass, with real work between the timers. */
async function pass(ms: number): Promise<void> {
  await vi.advanceTimersByTimeAsync(ms);
  for (let turn = 0; turn < 40; turn += 1)
    await new Promise((resolve) => setImmediate(resolve));
  await vi.advanceTimersByTimeAsync(0);
}

describe("direct-columnar session", () => {
  beforeEach(() => {
    stubBrowserFeatures();
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    // The rebuild-window tests stub `Date.now`; a leaked stub would silently
    // decide the budget in every test after them.
    vi.restoreAllMocks();
  });

  it("retries a bootstrap that got no answer, and never one the server answered 500", async () => {
    // A service that is not listening yet, or is between restarts behind a
    // proxy, makes `fetch` reject, which the transport reports as
    // NETWORK_ERROR and the bootstrap retries.
    let refusals = 0;
    const { client, fetcher } = makeClient(
      plan(),
      undefined,
      undefined,
      (inner) => async (input, init) => {
        if (String(input).endsWith("/v1/bootstrap") && refusals < 2) {
          refusals += 1;
          throw new TypeError("Failed to fetch");
        }
        return inner(input, init);
      },
    );
    expect(await settled(client)).toEqual({ state: "ready" });
    expect(refusals).toBe(2);
    expect(
      fetcher.mock.calls.filter(([input]) =>
        String(input).endsWith("/v1/bootstrap"),
      ),
    ).toHaveLength(3);
    await client.close();

    // A server that answered 500 is a decision, not a missing listener: the
    // client reports it without a second request.
    const refused = makeClient(
      plan(),
      undefined,
      undefined,
      (inner) => async (input, init) =>
        String(input).endsWith("/v1/bootstrap")
          ? new Response("no", { status: 500 })
          : inner(input, init),
    );
    expect(await settled(refused.client)).toMatchObject({ state: "error" });
    expect(
      refused.fetcher.mock.calls.filter(([input]) =>
        String(input).endsWith("/v1/bootstrap"),
      ),
    ).toHaveLength(1);
    await refused.client.close();
  });

  it("asks again for a bootstrap answered 503 INTERNAL_RETRYABLE, and reports a 503 naming another code at once", async () => {
    // calque answers 503 INTERNAL_RETRYABLE for the seconds it takes to
    // re-establish its replication session, and the bootstrap asks again on
    // the schedule it retries a network failure on.
    let refusals = 0;
    const { client, fetcher } = makeClient(
      plan(),
      undefined,
      undefined,
      (inner) => async (input, init) => {
        if (String(input).endsWith("/v1/bootstrap") && refusals < 2) {
          refusals += 1;
          return retryable();
        }
        return inner(input, init);
      },
    );
    expect(await settled(client)).toEqual({ state: "ready" });
    expect(refusals).toBe(2);
    expect(
      fetcher.mock.calls.filter(([input]) =>
        String(input).endsWith("/v1/bootstrap"),
      ),
    ).toHaveLength(3);
    await client.close();

    // A code this client does not know is a refusal it cannot judge.
    const refused = makeClient(
      plan(),
      undefined,
      undefined,
      (inner) => async (input, init) =>
        String(input).endsWith("/v1/bootstrap")
          ? new Response(JSON.stringify({ code: "NOT_SERVED" }), {
              status: 503,
            })
          : inner(input, init),
    );
    expect(await settled(refused.client)).toMatchObject({
      state: "error",
      error: { code: "SERVER_ERROR", recovery: "retry" },
    });
    expect(
      refused.fetcher.mock.calls.filter(([input]) =>
        String(input).endsWith("/v1/bootstrap"),
      ),
    ).toHaveLength(1);
    await refused.client.close();
  });

  describe("an answer that is not calque's", () => {
    // What a proxy answers for the seconds the server behind it is away, and
    // calque itself, before any route, when it is full.
    beforeEach(() => {
      vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
    });
    afterEach(() => {
      vi.useRealTimers();
    });

    const gateway = (status: number, retryAfter?: string): Response =>
      new Response("<h1>unavailable</h1>", {
        status,
        headers: retryAfter === undefined ? {} : { "retry-after": retryAfter },
      });

    /** A client whose first `count` requests to `suffix` meet `answer`. */
    function refusing(suffix: string, count: number, answer: () => Response) {
      const made = makeAttemptedClient(
        (inner) => async (input, init) =>
          String(input).endsWith(suffix) && made.requests(suffix) <= count
            ? answer()
            : inner(input, init),
      );
      return made;
    }

    for (const suffix of ["/v1/bootstrap", "/artifact-1"])
      for (const status of [429, 502, 503, 504])
        it(`asks ${suffix} again after a ${status}`, async () => {
          const { client, requests, auth } = refusing(suffix, 2, () =>
            gateway(status),
          );
          await vi.waitFor(() => expect(requests(suffix)).toBe(1));
          await pass(250);
          expect(requests(suffix)).toBe(2);
          expect(client.status).toEqual({ state: "initializing" });
          await pass(500);
          await vi.waitFor(() =>
            expect(client.status).toEqual({ state: "ready" }),
          );
          expect(requests(suffix)).toBe(3);
          expect(auth).toHaveBeenCalledTimes(1);
          vi.useRealTimers();
          await client.close();
        });

    it("waits as long as Retry-After asks", async () => {
      const { client, requests } = refusing("/v1/bootstrap", 1, () =>
        gateway(503, "5"),
      );
      await vi.waitFor(() => expect(requests("/v1/bootstrap")).toBe(1));
      await pass(4_900);
      expect(requests("/v1/bootstrap")).toBe(1);
      await pass(100);
      expect(requests("/v1/bootstrap")).toBe(2);
      vi.useRealTimers();
      await client.close();
    });

    it("reports a Retry-After longer than a load waits", async () => {
      const { client, requests } = refusing("/v1/bootstrap", 1, () =>
        gateway(503, "300"),
      );
      await vi.waitFor(() =>
        expect(client.status).toMatchObject({
          state: "error",
          error: {
            code: "SERVER_ERROR",
            recovery: "retry",
            message: "bootstrap failed with HTTP 503",
          },
        }),
      );
      expect(requests("/v1/bootstrap")).toBe(1);
      vi.useRealTimers();
      await client.close();
    });

    it("reports a bootstrap refused for the whole schedule", async () => {
      const { client, requests } = refusing("/v1/bootstrap", 7, () =>
        gateway(502),
      );
      await vi.waitFor(() => expect(requests("/v1/bootstrap")).toBe(1));
      for (const delayMs of [250, 500, 1_000, 2_000, 3_000])
        await pass(delayMs);
      expect(client.status).toEqual({ state: "initializing" });
      await pass(3_000);
      expect(client.status).toMatchObject({
        state: "error",
        error: { code: "SERVER_ERROR", recovery: "retry" },
      });
      expect(requests("/v1/bootstrap")).toBe(7);
      vi.useRealTimers();
      await client.close();
    });
  });

  describe("a load whose retries are spent", () => {
    beforeEach(() => {
      vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
    });
    afterEach(() => {
      vi.useRealTimers();
    });

    const cut = (): never => {
      throw new TypeError("Failed to fetch");
    };

    /** A client whose requests to `suffix` meet `answer` until it is `back`. */
    async function failed(answer: () => Response, suffix = "/v1/bootstrap") {
      const outage = { answer: answer as (() => Response) | undefined };
      const made = makeAttemptedClient(
        (inner) => async (input, init) =>
          outage.answer && String(input).endsWith(suffix)
            ? outage.answer()
            : inner(input, init),
      );
      await vi.waitFor(() => expect(made.requests(suffix)).toBe(1));
      for (let second = 0; second < 10; second += 1) await pass(1_000);
      expect(made.client.status.state).toBe("error");
      return { ...made, outage };
    }

    async function closed({ client }: Awaited<ReturnType<typeof failed>>) {
      vi.useRealTimers();
      await client.close();
    }

    for (const [name, answer, code, suffix] of [
      ["a cut bootstrap", cut, "NETWORK_ERROR", "/v1/bootstrap"],
      [
        "a bootstrap a gateway refused",
        () => new Response(null, { status: 502 }),
        "SERVER_ERROR",
        "/v1/bootstrap",
      ],
      [
        "a download a gateway refused",
        () => new Response(null, { status: 502 }),
        "SERVER_ERROR",
        "/artifact-1",
      ],
    ] as const)
      it(`loads once the server is back, after ${name}`, async () => {
        const made = await failed(answer, suffix);
        const { client, outage, auth } = made;
        expect(client.status).toMatchObject({ error: { code } });
        const statuses: string[] = [];
        client.subscribe(() => statuses.push(client.status.state));
        const live = client.db.events.query().subscribe();
        live.subscribe(() => undefined);
        await pass(0);
        expect(live.getSnapshot()).toMatchObject({ status: "error" });

        // A load can take several of these steps on a slow host.
        for (
          let step = 0;
          step < 24 || (auth.mock.calls.length < 6 && step < 200);
          step += 1
        )
          await pass(5_000);
        // The error it reports stays the one the application read.
        expect(statuses).toEqual([]);
        const grants = auth.mock.calls.length;
        expect(grants).toBeGreaterThan(4);

        outage.answer = undefined;
        for (let second = 0; second < 7; second += 1) await pass(1_000);
        await vi.waitFor(() =>
          expect(client.status).toEqual({ state: "ready" }),
        );
        expect(statuses).toEqual(["ready"]);
        // A load already on its way when the server came back needs no other.
        expect(auth.mock.calls.length).toBeLessThanOrEqual(grants + 1);
        await vi.waitFor(() =>
          expect(live.getSnapshot()).toMatchObject({
            status: "ready",
            result: [{ id: 1n, level: "error" }],
          }),
        );
        await closed(made);
      });

    it("keeps asking when auth() fails too", async () => {
      const made = await failed(cut);
      made.auth.mockImplementation(cut);
      for (let step = 0; step < 6; step += 1) await pass(5_000);
      expect(made.client.status).toMatchObject({
        state: "error",
        error: { code: "NETWORK_ERROR" },
      });
      made.auth.mockImplementation(() => ({ bearerToken: "token" }));
      made.outage.answer = undefined;
      for (let second = 0; second < 7; second += 1) await pass(1_000);
      await vi.waitFor(() =>
        expect(made.client.status).toEqual({ state: "ready" }),
      );
      await closed(made);
    });

    for (const status of [401, 500])
      it(`stops at a ${status}, and reports it`, async () => {
        const made = await failed(cut);
        made.outage.answer = () => new Response("no", { status });
        for (let second = 0; second < 7; second += 1) await pass(1_000);
        expect(made.client.status).toMatchObject({
          state: "error",
          error: { code: status === 401 ? "AUTH_FAILED" : "SERVER_ERROR" },
        });
        const asked = made.requests("/v1/bootstrap");
        await pass(60_000);
        expect(made.requests("/v1/bootstrap")).toBe(asked);
        await closed(made);
      });

    for (const code of ["ARTIFACT_PREPARING", "SCHEMA_SUSPENDED"])
      it(`loads once the server is done, however long it answers ${code}`, async () => {
        let waiting = true;
        const { client, requests } = makeAttemptedClient(
          (inner) => async (input, init) =>
            waiting && String(input).endsWith("/v1/bootstrap")
              ? preparing(1, code)
              : inner(input, init),
        );
        const statuses: string[] = [];
        client.subscribe(() => {
          const { state } = client.status;
          if (statuses.at(-1) !== state) statuses.push(state);
        });
        for (let step = 0; step < 200; step += 1) {
          if (client.status.state === "error") break;
          await pass(1_000);
        }
        expect(client.status).toMatchObject({ error: { code } });
        const asked = requests("/v1/bootstrap");
        for (let step = 0; step < 60; step += 1) await pass(5_000);
        expect(requests("/v1/bootstrap")).toBeGreaterThan(asked + 10);
        expect(statuses).toEqual(["preparing", "error"]);

        waiting = false;
        for (let second = 0; second < 7; second += 1) await pass(1_000);
        await vi.waitFor(() =>
          expect(client.status).toEqual({ state: "ready" }),
        );
        expect(statuses).toEqual(["preparing", "error", "ready"]);
        vi.useRealTimers();
        await client.close();
      });

    it("stops when the client closes", async () => {
      const made = await failed(cut);
      const asked = made.requests("/v1/bootstrap");
      await made.client.close();
      expect(vi.getTimerCount()).toBe(0);
      await pass(60_000);
      expect(made.requests("/v1/bootstrap")).toBe(asked);
    });

    for (const call of ["reset", "refresh"] as const)
      it(`gives way to ${call}()`, async () => {
        const made = await failed(cut);
        made.outage.answer = undefined;
        await made.client[call]();
        await vi.waitFor(() =>
          expect(made.client.status).toEqual({ state: "ready" }),
        );
        const asked = made.requests("/v1/bootstrap");
        await pass(60_000);
        expect(made.requests("/v1/bootstrap")).toBe(asked);
        await closed(made);
      });
  });

  describe("an auth() that gives no grant", () => {
    beforeEach(() => {
      vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
    });
    afterEach(() => {
      vi.useRealTimers();
    });

    const MINUTE = 60_000;
    const token = { bearerToken: "token" };
    const unreachable = (): never => {
      throw new TypeError("Failed to fetch");
    };
    const silent = () => new Promise<never>(() => undefined);

    async function passSeconds(seconds: number): Promise<void> {
      for (let second = 0; second < seconds; second += 1) await pass(1_000);
    }

    async function closed(client: { close(): Promise<void> }) {
      vi.useRealTimers();
      await client.close();
    }

    /**
     * A ready page showing a query, whose plan lives five minutes. Its server
     * ends the change stream with `code` once the poll is answered.
     */
    async function readyPage(code = "RESNAPSHOT_REQUIRED") {
      const store = new FakeRowStore(true);
      const grants = vi.fn<() => unknown>(() => token);
      const made = makeRebuildableClient(
        [
          {
            cursor: "cursor-p",
            marker: "epoch-one",
            change: { error: "the stream ended", code },
          },
          {
            cursor: "cursor-q",
            marker: "epoch-two",
            change: { cursor: "cursor-q" },
          },
        ],
        undefined,
        {
          store,
          auth: grants as () => { bearerToken: string },
          bootstrap: (index) =>
            new Response(
              JSON.stringify({
                ...planAt(index === 0 ? "cursor-p" : "cursor-q"),
                expiresAt: new Date(Date.now() + 5 * MINUTE).toISOString(),
              }),
              { headers: { "content-type": "application/json" } },
            ),
        },
      );
      const { client, poll } = made;
      await vi.waitFor(() => expect(client.status.state).toBe("ready"));
      const rows = client.db.events.query().subscribe();
      rows.subscribe(() => undefined);
      await rows.promise;
      await vi.waitFor(() => expect(poll.open).toBe(1));
      grants.mockClear();
      const erasures = store.erasures;
      return {
        ...made,
        rows,
        grants,
        erased: () => store.erasures - erasures,
      };
    }

    /**
     * That page once its stream has ended, `sleptMs` later by the clock.
     * `auth` answers every call from then on.
     */
    async function rebuilding(
      code: string,
      auth: () => { bearerToken: string } | Promise<never>,
      sleptMs = 0,
    ) {
      const page = await readyPage(code);
      page.grants.mockImplementation(auth);
      vi.setSystemTime(Date.now() + sleptMs);
      page.poll.answer();
      await vi.waitFor(() => expect(page.grants).toHaveBeenCalled());
      return page;
    }

    const shown = (marker: string) => ({
      status: "ready",
      result: [{ level: marker }, { level: marker }],
    });

    it("is asked again by a rebuild while the page's grant lasts, with its rows shown", async () => {
      const made = await rebuilding("RESNAPSHOT_REQUIRED", unreachable);
      const { client, rows, grants } = made;
      await passSeconds(4 * 60);
      expect(client.status.state).toBe("initializing");
      expect(rows.getSnapshot()).toMatchObject(shown("epoch-one"));
      expect(grants.mock.calls.length).toBeGreaterThan(30);
      expect(grants.mock.calls.length).toBeLessThan(70);

      grants.mockImplementation(() => token);
      await passSeconds(7);
      await vi.waitFor(() => expect(client.status).toEqual({ state: "ready" }));
      expect(rows.getSnapshot()).toMatchObject(shown("epoch-two"));
      expect(made.erased()).toBe(0);
      await closed(client);
    });

    for (const [name, answer] of [
      ["rejects", unreachable],
      ["never settles", silent],
    ] as const)
      it(`locks a rebuild whose auth() ${name} when the page's grant ends`, async () => {
        const { client, rows, grants, erased } = await rebuilding(
          "RESNAPSHOT_REQUIRED",
          answer,
        );
        await passSeconds(5 * 60 - 5);
        expect(client.status.state).toBe("initializing");
        expect(rows.getSnapshot()).toMatchObject(shown("epoch-one"));
        await passSeconds(6);
        expect(client.status).toMatchObject({
          state: "locked",
          reason: "expired",
        });
        expect(rows.getSnapshot()).toMatchObject({
          status: "error",
          error: { code: "AUTHORIZATION_EXPIRED" },
        });
        expect(erased()).toBeGreaterThan(0);
        const asked = grants.mock.calls.length;
        await passSeconds(60);
        expect(grants).toHaveBeenCalledTimes(asked);
        await closed(client);
      });

    it("ends a rebuild at its first rejection, without a lock, when the page's grant was already over", async () => {
      const { client, grants, erased } = await rebuilding(
        "RESNAPSHOT_REQUIRED",
        unreachable,
        6 * MINUTE,
      );
      await pass(0);
      expect(grants).toHaveBeenCalledTimes(1);
      expect(client.status).toMatchObject({
        state: "error",
        error: { code: "INTERNAL_ERROR" },
      });
      expect(erased()).toBe(0);
      await closed(client);
    });

    it("ends a rebuild at once when what it returns is malformed", async () => {
      const { client, grants } = await rebuilding(
        "RESNAPSHOT_REQUIRED",
        () => ({
          bearerToken: "",
        }),
      );
      await passSeconds(60);
      expect(client.status).toMatchObject({
        state: "error",
        error: { code: "AUTH_FAILED" },
      });
      expect(grants).toHaveBeenCalledTimes(1);
      await closed(client);
    });

    // The plan's own expiry is minutes away in these: the server's word on
    // the grant is what ends it.
    for (const [code, reason] of [
      ["AUTHORIZATION_EXPIRED", "expired"],
      ["AUTHORIZATION_REVOKED", "revoked"],
    ] as const) {
      it(`locks at its first rejection once the server answered ${code}`, async () => {
        const { client, grants } = await rebuilding(code, unreachable);
        await pass(0);
        expect(client.status).toMatchObject({ state: "locked", reason });
        await passSeconds(60);
        expect(grants).toHaveBeenCalledTimes(1);
        await closed(client);
      });

      it(`locks after 30 seconds of silence once the server answered ${code}`, async () => {
        const { client, grants } = await rebuilding(code, silent);
        await passSeconds(29);
        expect(client.status.state).toBe("initializing");
        await passSeconds(2);
        expect(client.status).toMatchObject({ state: "locked", reason });
        expect(grants).toHaveBeenCalledTimes(1);
        await closed(client);
      });
    }

    it("does not carry the old grant into a reset", async () => {
      const { client, rows, grants } = await readyPage();
      grants.mockImplementation(unreachable);
      const reset = client.reset();
      await pass(0);
      expect(rows.getSnapshot()).not.toMatchObject({ status: "ready" });
      await passSeconds(12);
      await reset;
      expect(client.status).toMatchObject({ state: "error" });
      await passSeconds(5 * 60);
      expect(client.status).toMatchObject({ state: "error" });
      await closed(client);
    });

    for (const [name, answer, seconds] of [
      ["rejected", unreachable, 1],
      ["did not settle for 30 seconds", silent, 32],
    ] as const)
      it(`is asked again by a first load when it ${name}`, async () => {
        const auth = vi.fn<() => unknown>(() => token);
        auth.mockImplementationOnce(answer);
        const { client } = makeClient(plan(), undefined, undefined, undefined, {
          auth,
        });
        await passSeconds(seconds);
        await vi.waitFor(() =>
          expect(client.status).toEqual({ state: "ready" }),
        );
        expect(auth).toHaveBeenCalledTimes(2);
        await closed(client);
      });

    it("is reported by a first load after the schedule, which then loads by itself", async () => {
      const auth = vi.fn<() => unknown>(unreachable);
      const { client } = makeClient(plan(), undefined, undefined, undefined, {
        auth,
      });
      await passSeconds(9);
      expect(client.status.state).toBe("initializing");
      await passSeconds(2);
      expect(client.status).toMatchObject({
        state: "error",
        error: {
          code: "INTERNAL_ERROR",
          message: "auth() failed: Failed to fetch",
        },
      });
      await passSeconds(60);
      auth.mockImplementation(() => token);
      await passSeconds(7);
      await vi.waitFor(() => expect(client.status).toEqual({ state: "ready" }));
      await closed(client);
    });
  });

  describe("a change request refused with no word from calque", () => {
    beforeEach(() => {
      vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    });
    afterEach(() => {
      vi.useRealTimers();
    });

    it("leaves the page ready when the next one is answered", async () => {
      const idle = controllableLongPoll();
      let polls = 0;
      const { client } = makeClient(plan(), (input, init) =>
        (polls += 1) === 1
          ? Promise.resolve(new Response(null, { status: 404 }))
          : idle.fetcher(input, init),
      );
      const statuses: string[] = [];
      client.subscribe(() => statuses.push(client.status.state));
      await vi.waitFor(() => expect(polls).toBe(1));
      await pass(1_000);
      expect(polls).toBe(2);
      expect(statuses).toEqual(["ready"]);
      vi.useRealTimers();
      await client.close();
    });

    it("is reported as the server's answer when every one is", async () => {
      const { client } = makeClient(plan(), () =>
        Promise.resolve(new Response(null, { status: 404 })),
      );
      await vi.waitFor(() => expect(client.status.state).toBe("ready"));
      for (let second = 0; second < 40; second += 1) await pass(1_000);
      expect(client.status).toMatchObject({
        state: "error",
        error: {
          code: "SERVER_ERROR",
          recovery: "retry",
          message: "change request failed with HTTP 404",
        },
      });
      vi.useRealTimers();
      await client.close();
    });
  });

  it("client_reports_preparing_and_activates_no_query_until_ready", async () => {
    // After a revocation the server answers 503 ARTIFACT_PREPARING with a
    // bounded Retry-After until the new generation's artifact is published.
    // While the client waits, the application sees that it is waiting and
    // nothing else: no engine is opened, no query resolves, and no collection
    // is partially visible.
    let preparingAnswers = 0;
    const { client, worker, workerFactory, fetcher } = makeClient(
      plan(),
      undefined,
      undefined,
      (inner) => async (input, init) => {
        if (String(input).endsWith("/v1/bootstrap") && preparingAnswers < 2) {
          preparingAnswers += 1;
          return preparing(1);
        }
        return inner(input, init);
      },
    );
    const observed: string[] = [];
    const stop = client.subscribe(() => observed.push(client.status.state));

    await until(
      () => client.status.state === "preparing",
      "the preparing status",
    );

    // A query asked for while preparing does not resolve, does not fail, and
    // does not reach an engine: there is no engine.
    let settledQuery = false;
    const rows = client.db.events
      .query()
      .where(eq("level", "error"))
      .run()
      .then((value) => {
        settledQuery = true;
        return value;
      });
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(settledQuery).toBe(false);
    expect(client.status).toEqual({ state: "preparing" });
    expect(workerFactory).not.toHaveBeenCalled();
    expect(worker.requests).toEqual([]);

    // The same query resolves when the artifact is published, against the
    // artifact -- one activation, one set of rows, no partial answer before it.
    expect(await rows).toEqual([{ id: 1n, level: "error" }]);
    await vi.waitFor(() => expect(client.status).toEqual({ state: "ready" }));
    expect(preparingAnswers).toBe(2);
    expect(
      fetcher.mock.calls.filter(([input]) =>
        String(input).endsWith("/v1/bootstrap"),
      ),
    ).toHaveLength(3);
    // The application saw the wait, and saw it before readiness.
    expect(observed.indexOf("preparing")).toBeGreaterThanOrEqual(0);
    expect(observed.indexOf("preparing")).toBeLessThan(
      observed.lastIndexOf("ready"),
    );
    stop();
    await client.close();
  }, 20_000);

  it("waits out a SCHEMA_SUSPENDED bootstrap as it waits out a preparing one, and reports it past the bound", async () => {
    let suspendedAnswers = 0;
    const waiting = makeClient(
      plan(),
      undefined,
      undefined,
      (inner) => async (input, init) => {
        if (String(input).endsWith("/v1/bootstrap") && suspendedAnswers < 2) {
          suspendedAnswers += 1;
          return preparing(1, "SCHEMA_SUSPENDED");
        }
        return inner(input, init);
      },
    );
    await until(
      () => waiting.client.status.state === "preparing",
      "the preparing status",
    );
    expect(await waiting.client.db.events.query().run()).toEqual([
      { id: 1n, level: "error" },
    ]);
    expect(waiting.client.status).toEqual({ state: "ready" });
    expect(suspendedAnswers).toBe(2);
    await waiting.client.close();

    const now = Date.now.bind(Date);
    let held = 0;
    vi.spyOn(Date, "now").mockImplementation(() => now() + held);
    const giving = makeClient(
      plan(),
      undefined,
      undefined,
      (inner) => async (input, init) => {
        if (!String(input).endsWith("/v1/bootstrap")) return inner(input, init);
        held += 45_000;
        return preparing(1, "SCHEMA_SUSPENDED");
      },
    );
    for (let waited = 0; giving.client.status.state !== "error"; waited += 50) {
      if (waited > 10_000) throw new Error("the client never gave up");
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    expect(giving.client.status).toMatchObject({
      state: "error",
      error: { code: "SCHEMA_SUSPENDED", recovery: "retry" },
    });
    await giving.client.close();
  }, 20_000);

  it("bounds a preparing wait by wall time when the server holds each request open", async () => {
    // A server building a tenant's first working set holds the request open
    // before answering preparing, so the Retry-After values alone undercount
    // the wait.
    const now = Date.now.bind(Date);
    let held = 0;
    vi.spyOn(Date, "now").mockImplementation(() => now() + held);
    let bootstraps = 0;
    const { client } = makeClient(
      plan(),
      undefined,
      undefined,
      (inner) => async (input, init) => {
        if (!String(input).endsWith("/v1/bootstrap")) return inner(input, init);
        bootstraps += 1;
        held += 45_000;
        return preparing(1);
      },
    );
    for (let waited = 0; client.status.state !== "error"; waited += 50) {
      if (waited > 10_000) throw new Error("the client never gave up");
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    expect(bootstraps).toBe(4);
    await client.close();
  }, 20_000);

  it("reports no preparing status for a bootstrap answered after the client closed", async () => {
    const answer: PromiseWithResolvers<void> = Promise.withResolvers();
    let bootstraps = 0;
    const { client } = makeClient(
      plan(),
      undefined,
      undefined,
      (inner) => async (input, init) => {
        if (!String(input).endsWith("/v1/bootstrap")) return inner(input, init);
        bootstraps += 1;
        await answer.promise;
        return preparing(1);
      },
    );
    await until(() => bootstraps === 1, "the bootstrap request");
    const observed: string[] = [];
    client.subscribe(() => observed.push(client.status.state));
    await client.close();
    answer.resolve();
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(client.status).toEqual({ state: "closed" });
    expect(observed).not.toContain("preparing");
    expect(bootstraps).toBe(1);
  });

  it("sends no further bootstrap once the client closes during a preparing wait", async () => {
    let bootstraps = 0;
    const { client } = makeClient(
      plan(),
      undefined,
      undefined,
      (inner) => async (input, init) => {
        if (!String(input).endsWith("/v1/bootstrap")) return inner(input, init);
        bootstraps += 1;
        return preparing(1);
      },
    );
    await until(
      () => client.status.state === "preparing",
      "the preparing status",
    );
    await client.close();
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(bootstraps).toBe(1);
    expect(client.status).toEqual({ state: "closed" });
  });

  it("abandons the bootstrap retry schedule when the client closed during a delay", async () => {
    // The schedule spans up to 9.75 s. A client closed inside one of its
    // delays must not send the request the delay was waiting to send: the
    // authorization snapshot it would carry belongs to a session that is
    // gone, and the answer has no mount to open.
    let attempts = 0;
    const { client } = makeClient(
      plan(),
      undefined,
      undefined,
      (inner) => async (input, init) => {
        if (String(input).endsWith("/v1/bootstrap")) {
          attempts += 1;
          throw new TypeError("Failed to fetch");
        }
        return inner(input, init);
      },
    );
    for (let attempt = 0; attempts === 0 && attempt < 200; attempt += 1)
      await new Promise((resolve) => setTimeout(resolve, 5));
    expect(attempts).toBe(1);
    await client.close();
    // Well past the schedule's first delay (250 ms).
    await new Promise((resolve) => setTimeout(resolve, 400));
    expect(attempts).toBe(1);
    expect(client.status).toEqual({ state: "closed" });
  });

  it("does not open a retry delay for a bootstrap whose client already closed", async () => {
    // The other half of the same guard: a refusal that lands after the client
    // closed must not start the schedule's timer at all, so a `close()` is not
    // held behind up to 3 s of sleeping before the request is abandoned.
    const delays: number[] = [];
    const realSetTimeout = globalThis.setTimeout;
    vi.stubGlobal("setTimeout", ((
      handler: TimerHandler,
      timeout?: number,
      ...rest: unknown[]
    ) => {
      if (timeout !== undefined) delays.push(timeout);
      return realSetTimeout(handler as () => void, timeout, ...rest);
    }) as typeof globalThis.setTimeout);
    let attempts = 0;
    let refuse!: (error: unknown) => void;
    const { client } = makeClient(
      plan(),
      undefined,
      undefined,
      (inner) => async (input, init) => {
        if (String(input).endsWith("/v1/bootstrap")) {
          attempts += 1;
          if (attempts === 1)
            return await new Promise<Response>((_resolve, reject) => {
              refuse = reject;
            });
          throw new TypeError("Failed to fetch");
        }
        return inner(input, init);
      },
    );
    for (let attempt = 0; attempts === 0 && attempt < 200; attempt += 1)
      await new Promise((resolve) => realSetTimeout(resolve, 5));
    expect(attempts).toBe(1);
    await client.close();
    refuse(new TypeError("Failed to fetch"));
    await new Promise((resolve) => realSetTimeout(resolve, 50));
    expect(attempts).toBe(1);
    expect(delays).not.toContain(250);
  });
});
