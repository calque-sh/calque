import { mutation } from "@calque/protocol";
import { fromBinary } from "@bufbuild/protobuf";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { stubBrowserFeatures } from "../browser.fixture.js";
import {
  acceptedResponder,
  controllableLongPoll,
  makeClient,
  NO_AUTOMATIC_RESENDS,
  outcomeResponder,
  plan,
  settled,
  until,
} from "./session.fixture.js";

/** A ready client, the catch-up requests it sent, and a hand-answered poll. */
async function readyClient(respond: typeof fetch = acceptedResponder) {
  const poll = controllableLongPoll();
  const sent: { url: string; command: string; footprint: unknown }[] = [];
  const mutationFetch: typeof fetch = (input, init) => {
    const envelope = fromBinary(
      mutation.MutationBatchRequestSchema,
      new Uint8Array(init?.body as ArrayBuffer),
    ).mutations[0];
    sent.push({
      url: String(input instanceof Request ? input.url : input),
      command: envelope?.commandName ?? "",
      footprint: envelope?.declaredFootprint?.rows,
    });
    return respond(input, init);
  };
  const made = makeClient(
    plan(),
    poll.fetcher,
    mutationFetch,
    undefined,
    NO_AUTOMATIC_RESENDS,
  );
  expect(await settled(made.client)).toEqual({ state: "ready" });
  return { ...made, poll, sent };
}

/** What `call` has done so far, without waiting for it. */
function watch(call: Promise<void>) {
  const seen = { state: "waiting", error: undefined as unknown };
  call.then(
    () => (seen.state = "caught up"),
    (error: unknown) => {
      seen.state = "failed";
      seen.error = error;
    },
  );
  return seen;
}

describe("catchUp", () => {
  beforeEach(() => stubBrowserFeatures());
  afterEach(() => vi.unstubAllGlobals());

  it("resolves on the echo of its mark and not on the server's reply", async () => {
    const { client, poll, sent } = await readyClient();
    const statuses = vi.fn();
    client.subscribeMutations(statuses);
    const call = watch(client.catchUp());
    await until(() => sent.length === 1, "the mark");
    expect(sent[0]).toEqual({
      url: "https://sync.test/root/v1/catch-up",
      command: "calque:catch-up",
      footprint: [],
    });
    await until(() => poll.open === 1, "the poll carrying the mark");
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(call.state).toBe("waiting");
    poll.answer();
    await until(() => call.state === "caught up", "the echo");
    // A mark is not a write: no "saving" indicator hears of it.
    expect(statuses).not.toHaveBeenCalled();
    await client.close();
  });

  it("sends calls made while a mark is out one later mark between them", async () => {
    const { client, poll, sent } = await readyClient();
    const first = watch(client.catchUp());
    await until(() => sent.length === 1, "the first mark");
    const later = [watch(client.catchUp()), watch(client.catchUp())];
    await until(() => poll.open === 1, "the poll carrying the mark");
    poll.answer();
    await until(() => first.state === "caught up", "the first echo");
    expect(later.map(({ state }) => state)).toEqual(["waiting", "waiting"]);
    await until(() => sent.length === 2, "the shared mark");
    await until(() => poll.open === 1, "the poll carrying the shared mark");
    poll.answer();
    await until(
      () => later.every(({ state }) => state === "caught up"),
      "the shared echo",
    );
    expect(sent).toHaveLength(2);
    await client.close();
  });

  it("marks again after a rebuild lost the mark", async () => {
    const { client, sent } = await readyClient();
    const call = watch(client.catchUp());
    await until(() => sent.length === 1, "the mark");
    await client.reset();
    await until(() => sent.length === 2, "the mark of the new mount");
    expect(call.state).toBe("waiting");
    await client.close();
    await until(() => call.state === "failed", "the close");
    expect(call.error).toMatchObject({ code: "CLOSED" });
  });

  it("stops waiting once its signal aborts, and refuses one already aborted", async () => {
    const { client, sent } = await readyClient();
    const controller = new AbortController();
    const call = watch(client.catchUp({ signal: controller.signal }));
    await until(() => sent.length === 1, "the mark");
    controller.abort();
    await until(() => call.state === "failed", "the abort");
    expect(call.error).toMatchObject({ code: "CANCELLED" });
    await expect(
      client.catchUp({ signal: AbortSignal.abort() }),
    ).rejects.toMatchObject({ code: "CANCELLED" });
    await client.close();
  });

  it("says when the server is older than the route, and serves the next call", async () => {
    let status = 404;
    const { client, poll, sent } = await readyClient((input, init) =>
      status === 404
        ? Promise.resolve(new Response("not found", { status }))
        : acceptedResponder(input, init),
    );
    await expect(client.catchUp()).rejects.toMatchObject({
      code: "MUTATION_REJECTED",
      message: expect.stringContaining("no catch-up route") as string,
    });
    status = 200;
    const call = watch(client.catchUp());
    await until(() => sent.length === 2, "the second mark");
    await until(() => poll.open === 1, "the poll carrying the mark");
    poll.answer();
    await until(() => call.state === "caught up", "the echo");
    await client.close();
  });

  it("keeps nothing pending after a mark no answer came for", async () => {
    const { client, worker } = await readyClient(() =>
      Promise.reject(new TypeError("network down")),
    );
    await expect(client.catchUp()).rejects.toMatchObject({
      code: "MUTATION_AMBIGUOUS",
    });
    const mark = worker.requests.find(({ type }) => type === "mutate");
    const id = mark?.mutationId as string;
    expect(client.mutationStatus(id)).toBeUndefined();
    expect(
      worker.requests.some(
        ({ type, mutationId }) => type === "drop" && mutationId === id,
      ),
    ).toBe(true);
    await client.close();
  });

  it("rejects when the server refuses the command", async () => {
    const { client } = await readyClient(
      outcomeResponder(mutation.MutationOutcomeCode.REJECTED_AUTHORIZATION),
    );
    await expect(client.catchUp()).rejects.toMatchObject({
      code: "MUTATION_REJECTED",
    });
    await client.close();
  });
});
