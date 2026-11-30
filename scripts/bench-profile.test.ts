import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import {
  probeChains,
  readProfileTrace,
  sourceMapPlace,
} from "./bench-profile.ts";

const PID = 10;
const MAIN = 1;
const WORKER = 2;
const WORKER_URL =
  "https://127.0.0.1:1/assets/columnar-browser-worker-entry-BMPMJG0W.js";

const frame = (functionName: string, url = WORKER_URL) => ({
  functionName,
  url,
  lineNumber: 1,
  columnNumber: 0,
});

function trace(): string[] {
  const event = (fields: object) =>
    JSON.stringify({ pid: PID, ts: 0, ...fields });
  return [
    event({
      name: "thread_name",
      ph: "M",
      tid: MAIN,
      args: { name: "CrRendererMain" },
    }),
    event({
      name: "thread_name",
      ph: "M",
      tid: WORKER,
      args: { name: "DedicatedWorker thread" },
    }),
    event({ name: "calque-profile-sync", ph: "I", tid: MAIN, ts: 1_000_000 }),
    event({
      name: "Profile",
      ph: "P",
      tid: WORKER,
      id: "0x1",
      args: { data: { startTime: 1_090_000 } },
    }),
    event({
      name: "ProfileChunk",
      ph: "P",
      tid: WORKER,
      id: "0x1",
      args: {
        data: {
          cpuProfile: {
            nodes: [
              { id: 1, callFrame: { functionName: "(root)" } },
              { id: 2, parent: 1, callFrame: { functionName: "(idle)" } },
              { id: 3, parent: 1, callFrame: frame("runQuery") },
              { id: 4, parent: 3, callFrame: frame("groupRows") },
            ],
            samples: [2, 4, 3, 2, 2],
          },
          timeDeltas: [0, 40_000, 1_000, 1_000, 18_000],
        },
      },
    }),
    event({
      name: "Profile",
      ph: "P",
      tid: MAIN,
      id: "0x2",
      args: { data: { startTime: 1_090_000 } },
    }),
    event({
      name: "ProfileChunk",
      ph: "P",
      tid: MAIN,
      id: "0x2",
      args: {
        data: {
          cpuProfile: {
            nodes: [
              { id: 1, callFrame: { functionName: "(root)" } },
              { id: 2, parent: 1, callFrame: { functionName: "(idle)" } },
              {
                id: 3,
                parent: 1,
                callFrame: frame(
                  "render",
                  "https://127.0.0.1:1/assets/page-DeacBdnH.js",
                ),
              },
            ],
            samples: [2, 2, 3, 2],
          },
          timeDeltas: [0, 45_000, 3_000, 12_000],
        },
      },
    }),
    event({
      name: "ThreadControllerImpl::RunTask",
      ph: "X",
      tid: MAIN,
      ts: 1_125_900,
      dur: 300,
    }),
    event({ name: "ResourceReceivedData", ph: "I", tid: MAIN, ts: 1_126_000 }),
    event({
      name: "SchedulePostMessage",
      ph: "s",
      tid: MAIN,
      ts: 1_126_100,
      id: 7,
    }),
    event({
      name: "ThreadControllerImpl::RunTask",
      ph: "X",
      tid: WORKER,
      ts: 1_126_140,
      dur: 560,
    }),
    event({
      name: "SchedulePostMessage",
      ph: "f",
      tid: WORKER,
      ts: 1_126_150,
      id: 7,
    }),
    event({
      name: "SchedulePostMessage",
      ph: "s",
      tid: WORKER,
      ts: 1_126_650,
      id: 8,
    }),
    event({
      name: "ThreadControllerImpl::RunTask",
      ph: "X",
      tid: MAIN,
      ts: 1_126_690,
      dur: 110,
    }),
    event({
      name: "SchedulePostMessage",
      ph: "f",
      tid: MAIN,
      ts: 1_126_700,
      id: 8,
    }),
    event({ name: "Paint", ph: "X", tid: MAIN, ts: 1_141_000, dur: 200 }),
  ];
}

const probe = {
  k: 3,
  warmup: false,
  tBeforeMs: 600,
  split: { leftMs: 610 },
  judgement: { matchMs: 645 },
  publications: [
    { atMs: 610, changedCollections: ["issues"] },
    { atMs: 630, changedCollections: ["events"] },
  ],
};

test("a probe's chain follows its bytes through the worker to its publication, paint and frame", () => {
  const chains = probeChains(
    readProfileTrace(trace()),
    500,
    [probe, { ...probe, k: 2, warmup: true }],
    (called) => called.functionName,
  );
  assert.equal(chains.length, 1);
  const [chain] = chains;
  assert.ok(chain);
  const rounded = (value: number | null) =>
    value === null ? null : Math.round(value * 100) / 100;
  assert.deepEqual(
    [
      chain.leftMs,
      chain.arrivedMs,
      chain.postedMs,
      chain.startedMs,
      chain.answeredMs,
      chain.publishedMs,
      chain.paintedMs,
      chain.frameMs,
    ].map(rounded),
    [10, 26, 26.1, 26.15, 26.65, 30, 41, 45],
  );
  assert.equal(chain.worker?.busyMs, 2);
  assert.deepEqual(chain.worker?.self, [
    ["groupRows", 1],
    ["runQuery", 1],
  ]);
  assert.deepEqual(chain.worker?.total, [
    ["runQuery", 2],
    ["groupRows", 1],
  ]);
  assert.equal(chain.main?.busyMs, 2);
});

test("a probe whose publication no worker answer precedes keeps its frame and loses its bytes", () => {
  const [chain] = probeChains(
    readProfileTrace(trace()),
    500,
    [
      {
        ...probe,
        tBeforeMs: 625,
        split: null,
        publications: [{ atMs: 640, changedCollections: ["events"] }],
      },
    ],
    (called) => called.functionName,
  );
  assert.equal(chain?.arrivedMs, null);
  assert.equal(chain?.startedMs, null);
  assert.equal(chain?.leftMs, null);
  assert.equal(chain?.frameMs, 20);
});

test("a frame in a mapped asset is placed on its source line, one without a script as native", () => {
  const directory = mkdtempSync(join(tmpdir(), "bench-profile-"));
  try {
    writeFileSync(
      join(directory, "a-ABCDEFGH.js.map"),
      JSON.stringify({
        version: 3,
        sources: ["../../../packages/core/src/a.ts"],
        sourcesContent: ["const x = 1;\nfunction apply() {}\n"],
        names: [],
        mappings: ";AACA",
      }),
    );
    const place = sourceMapPlace(directory);
    assert.equal(
      place(frame("e", "https://127.0.0.1:1/assets/a-ABCDEFGH.js")),
      "packages/core/src/a.ts:2 function apply() {}",
    );
    assert.equal(
      place({
        functionName: "encode",
        url: "",
        lineNumber: -1,
        columnNumber: -1,
      }),
      "(native) encode",
    );
    assert.equal(
      place(frame("t", "https://127.0.0.1:1/assets/b-ABCDEFGH.js")),
      "b.js:2 t",
    );
  } finally {
    rmSync(directory, { recursive: true });
  }
});
