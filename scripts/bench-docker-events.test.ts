import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import {
  DISTURBANCE_LEAD_MS,
  DOCKER_EVENTS_FILE,
  type DockerEvent,
  dockerEvent,
  dockerEventsSummary,
  disturbedSamples,
} from "./bench-docker-events.ts";

const line = (action: string, name: string, at: number, labels = {}) =>
  JSON.stringify({
    Type: "container",
    Action: action,
    Actor: {
      ID: `id-of-${name}`,
      Attributes: { name, image: `image-of-${name}`, ...labels },
    },
    scope: "local",
    time: Math.floor(at / 1000),
    timeNano: at * 1e6,
  });

test("another project's container is kept by a hash of its id alone", () => {
  const foreign = dockerEvent(
    line("health_status: healthy", "someone-db-1", 5_000),
    1_000,
  );
  assert.deepEqual(
    { ...foreign, container: foreign?.container.slice(0, 6) },
    { atMs: 4_000, action: "health_status", container: "other ", own: false },
  );
  assert.match(foreign?.container ?? "", /^other [0-9a-f]{12}$/u);
  assert.doesNotMatch(JSON.stringify(foreign), /someone|image-of/u);
  for (const [name, labels] of [
    ["calque-bench", {}],
    ["calque-bench-calque", {}],
    ["comp001-electric", {}],
    ["comp003-sync-store", {}],
    ["eager_turing", { "calque.bench": "true" }],
  ] as const)
    assert.equal(dockerEvent(line("die", name, 1, labels), 0)?.own, true, name);
  assert.equal(dockerEvent("not json", 0), null);
  assert.equal(dockerEvent(JSON.stringify({ Action: "start" }), 0), null);
});

const event = (atMs: number, action = "start", own = false): DockerEvent => ({
  atMs,
  action,
  container: own ? "calque-bench" : "other 0123456789ab",
  own,
});

test("a judged sample is disturbed by another container inside its window or the lead before it", () => {
  const records = [
    { name: "reference-0", writtenAtMs: 100_000, warmup: false },
    {
      name: "prepare-0",
      startedAtMs: 170_000,
      writtenAtMs: 200_000,
      warmup: false,
    },
    { name: "cold-0", writtenAtMs: 300_000, warmup: false },
    { name: "cold-1", writtenAtMs: 400_000, warmup: false },
    { name: "bootstrap-probe", writtenAtMs: 550_000, warmup: false },
    { name: "probe-0", writtenAtMs: 600_000, warmup: true },
    {
      name: "realtime-0",
      startedAtMs: 450_000,
      writtenAtMs: 600_000,
      warmup: false,
    },
    { name: "probe-1", writtenAtMs: 600_000, warmup: false },
  ];
  const at = (events: DockerEvent[]) =>
    disturbedSamples(records, events, 0).map((sample) => sample.sample);
  assert.deepEqual(at([]), []);
  assert.deepEqual(at([event(330_000)]), ["cold-1"]);
  assert.deepEqual(at([event(330_000 - DISTURBANCE_LEAD_MS)]), [
    "cold-0",
    "cold-1",
  ]);
  assert.deepEqual(at([event(30_000)]), []);
  assert.deepEqual(at([event(105_000)]), []);
  assert.deepEqual(at([event(150_000)]), ["prepare-0", "cold-0"]);
  assert.deepEqual(at([event(420_000)]), ["probe-1"]);
  assert.deepEqual(at([event(500_000, "die")]), ["probe-1"]);
  assert.deepEqual(at([event(330_000, "create")]), []);
  assert.deepEqual(at([event(330_000, "destroy")]), []);
  assert.deepEqual(at([event(330_000, "start", true)]), []);
  for (const action of ["start", "restart", "stop", "kill", "die", "oom"])
    assert.deepEqual(at([event(330_000, action)]), ["cold-1"], action);
  assert.deepEqual(disturbedSamples(records, [event(330_000)], 0)[0], {
    sample: "cold-1",
    events: [
      { atMs: 330_000, action: "start", container: "other 0123456789ab" },
    ],
  });
});

test("the summary reads the run's events file and its records", () => {
  const directory = mkdtempSync(join(tmpdir(), "bench-docker-events-"));
  mkdirSync(join(directory, "samples"));
  const write = (name: string, writtenAtMs: number) =>
    writeFileSync(
      join(directory, "samples", `${name}.json`),
      JSON.stringify({ kind: name, writtenAtMs }),
    );
  write("prepare-0", 200_000);
  write("cold-0", 300_000);
  writeFileSync(join(directory, "samples", "cold-1.json"), "{ half");
  writeFileSync(
    join(directory, DOCKER_EVENTS_FILE),
    [event(250_000), event(260_000, "start", true), event(900_000)]
      .map((e) => `${JSON.stringify(e)}\n`)
      .join("") + '{"atMs": 1',
  );
  const summary = dockerEventsSummary(directory, 0, {
    recorded: true,
    failure: null,
    clockOffsetMs: 3,
  }) as {
    recorded: boolean;
    otherContainerEvents: number;
    disturbed: { sample: string }[];
  };
  assert.equal(summary.recorded, true);
  assert.equal(summary.otherContainerEvents, 2);
  assert.deepEqual(
    summary.disturbed.map((sample) => sample.sample),
    ["cold-0"],
  );
  const unread = dockerEventsSummary(directory, 0, null) as {
    recorded: boolean;
    failure: string;
  };
  assert.equal(unread.recorded, false);
  assert.match(unread.failure, /never started/u);
});
