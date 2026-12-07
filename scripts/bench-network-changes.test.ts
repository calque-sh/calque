import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { judgedWindows } from "./bench-docker-events.ts";
import {
  NETWORK_CHANGE_LEAD_MS,
  NETWORK_CHANGES_FILE,
  networkChange,
  networkChangesSummary,
  networkDisturbed,
  readNetworkChanges,
} from "./bench-network-changes.ts";

const logLine = (timestamp: string, message: string) =>
  JSON.stringify({
    timestamp,
    eventMessage: message,
    processImagePath: "/usr/libexec/configd",
  });

const CHANGED = "network changed: v4(en0:192.0.2.7) v6(en0:2001:db8::7) DNS!";

test("a configd network change is kept by its time alone", () => {
  const change = networkChange(
    logLine("2026-12-07 10:17:16.888877+0100", CHANGED),
  );
  assert.deepEqual(change, { atMs: Date.parse("2026-12-07T09:17:16.888Z") });
  assert.doesNotMatch(JSON.stringify(change), /192\.0\.2|2001:db8|en0/u);
  assert.equal(
    networkChange(logLine("2026-12-07 10:17:16.888877+0100", "en0: RDNSS")),
    null,
  );
  assert.equal(networkChange(logLine("yesterday", CHANGED)), null);
  assert.equal(networkChange('{"count":4,"finished":1}'), null);
  assert.equal(networkChange("not json"), null);
});

const records = [
  {
    name: "prepare-0",
    startedAtMs: 100_000,
    writtenAtMs: 200_000,
    warmup: false,
  },
  { name: "cold-0", writtenAtMs: 300_000, warmup: false },
  { name: "cold-1", writtenAtMs: 400_000, warmup: false },
  {
    name: "realtime-0",
    startedAtMs: 450_000,
    writtenAtMs: 600_000,
    warmup: false,
  },
  {
    name: "probe-0",
    writtenAtMs: 600_000,
    warmup: true,
    spanMs: [460_000, 460_030] as const,
  },
  {
    name: "probe-1",
    writtenAtMs: 600_000,
    warmup: false,
    spanMs: [500_000, 500_030] as const,
  },
  { name: "probe-2", writtenAtMs: 600_000, warmup: false },
];

test("a network change disturbs the visit or probe it falls in, a probe only from a second before its commit to its paint", () => {
  const at = (...changes: number[]) =>
    networkDisturbed(
      judgedWindows(records, 0),
      changes.map((atMs) => ({ atMs })),
    ).map((sample) => sample.sample);
  assert.deepEqual(at(), []);
  // A preparation never reaches the browser.
  assert.deepEqual(at(150_000), []);
  assert.deepEqual(at(350_000), ["cold-1"]);
  assert.deepEqual(at(300_000 - NETWORK_CHANGE_LEAD_MS - 1), ["cold-0"]);
  assert.deepEqual(at(300_000 - NETWORK_CHANGE_LEAD_MS), ["cold-0", "cold-1"]);
  // probe-2 says nothing of its span, so it takes its session's window.
  assert.deepEqual(at(460_000), ["probe-2"]);
  assert.deepEqual(at(500_000 - NETWORK_CHANGE_LEAD_MS), [
    "probe-1",
    "probe-2",
  ]);
  assert.deepEqual(at(500_030), ["probe-1", "probe-2"]);
  assert.deepEqual(at(500_031), ["probe-2"]);
  assert.deepEqual(at(700_000), []);
  assert.deepEqual(
    networkDisturbed(judgedWindows(records, 0), [
      { atMs: 499_900 },
      { atMs: 500_010 },
    ]).find((sample) => sample.sample === "probe-1"),
    { sample: "probe-1", changes: [499_900, 500_010] },
  );
});

test("the summary reads the run's changes and places each probe by its session's clock", () => {
  const directory = mkdtempSync(join(tmpdir(), "bench-network-changes-"));
  mkdirSync(join(directory, "samples"));
  const write = (name: string, record: object) =>
    writeFileSync(
      join(directory, "samples", `${name}.json`),
      JSON.stringify(record),
    );
  // The session's monotonic clock reads 1,000 s less than this host's.
  write("realtime-0", {
    startedAtMs: 450_000,
    writtenAtMs: 600_000,
    clock: { monotonicMinusEpochSeconds: -1_000 },
  });
  write("probe-1", {
    writtenAtMs: 600_000,
    tBeforeMs: -500_000,
    judgement: { matchMs: -499_970 },
  });
  write("probe-2", {
    writtenAtMs: 600_000,
    tBeforeMs: -480_000,
    judgement: { matchMs: -479_970 },
  });
  writeFileSync(
    join(directory, NETWORK_CHANGES_FILE),
    `${JSON.stringify({ atMs: 500_010 })}\n{"atMs": 1`,
  );
  const summary = networkChangesSummary(directory, 0, {
    recorded: true,
    failure: null,
  }) as { recorded: boolean; changes: number; disturbed: object[] };
  assert.equal(summary.recorded, true);
  assert.equal(summary.changes, 1);
  assert.deepEqual(summary.disturbed, [
    { sample: "probe-1", changes: [500_010] },
  ]);
  const unread = networkChangesSummary(directory, 0, null) as {
    recorded: boolean;
    failure: string;
  };
  assert.equal(unread.recorded, false);
  assert.match(unread.failure, /never read/u);
});

test("the log is read in UTC over the run and the lead before it, and a failed, cut or missing log is unread", async () => {
  const directory = mkdtempSync(join(tmpdir(), "bench-network-changes-"));
  const read = (stdout: string, into = directory) => {
    let asked: readonly string[] = [];
    const reading = readNetworkChanges(
      into,
      Date.parse("2026-12-07T09:17:00.500Z"),
      Date.parse("2026-12-07T09:18:00.500Z"),
      "darwin",
      (file, args) => {
        asked = [file, ...args];
        return Promise.resolve({ stdout });
      },
    );
    return reading.then((result) => ({ result, asked }));
  };
  const changes = [
    logLine("2026-12-07 10:17:16.888877+0100", CHANGED),
    logLine("2026-12-07 10:17:17.085872+0100", CHANGED),
  ];
  const { result, asked } = await read(
    [...changes, '{"count":2,"finished":1}', ""].join("\n"),
  );
  assert.deepEqual(result, { recorded: true, failure: null });
  assert.equal(asked[0], "/usr/bin/log");
  assert.ok(asked.includes("ndjson"));
  const after = (flag: string) => asked[asked.indexOf(flag) + 1];
  // Whole seconds, the start a second earlier and the end a second later.
  assert.equal(after("--start"), "2026-12-07 09:16:59+0000");
  assert.equal(after("--end"), "2026-12-07 09:18:01+0000");
  assert.match(asked.at(-1) ?? "", /configd.*network changed/u);
  assert.deepEqual(
    readFileSync(join(directory, NETWORK_CHANGES_FILE), "utf8")
      .trim()
      .split("\n")
      .map((line) => JSON.parse(line) as unknown),
    [
      { atMs: Date.parse("2026-12-07T09:17:16.888Z") },
      { atMs: Date.parse("2026-12-07T09:17:17.085Z") },
    ],
  );
  const cut = await read(changes.join("\n"));
  assert.equal(cut.result.recorded, false);
  assert.match(cut.result.failure ?? "", /ended before the count/u);
  const unwritable = await read(
    '{"count":0,"finished":1}',
    join(directory, "missing"),
  );
  assert.equal(unwritable.result.recorded, false);
  assert.match(unwritable.result.failure ?? "", /could not be written/u);
  const failed = await readNetworkChanges(directory, 0, 1, "darwin", () =>
    Promise.reject(new Error("log: not permitted")),
  );
  assert.equal(failed.recorded, false);
  assert.match(failed.failure ?? "", /^log show failed: .*not permitted/u);
  const linux = await readNetworkChanges(directory, 0, 1, "linux", () => {
    throw new Error("never asked");
  });
  assert.equal(linux.recorded, false);
  assert.match(linux.failure ?? "", /linux/u);
});
