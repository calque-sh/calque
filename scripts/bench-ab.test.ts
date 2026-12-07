import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import {
  armOf,
  type Block,
  blockArguments,
  compareBlocks,
  blockFailure,
  engagementMissed,
  judgeAb,
  median,
  metricSamples,
  parseAbArguments,
  parseVmReading,
  percentile,
  plannedCounts,
  rerunReason,
  vmLoss,
} from "./bench-ab.ts";

const ROWS = { issues: 70, events: 30 };
const PAGE = "https://127.0.0.1:45601";
const SYNC = "https://127.0.0.1:45615";

const write = (directory: string, name: string, record: object) => {
  writeFileSync(join(directory, name), JSON.stringify(record));
};

/** The summary of a run whose every check held, with `result` and `extra` laid over it. */
const summary = (result: object = {}, extra: object = {}) => ({
  plan: { edge: { syncEncode: false } },
  result: {
    rows: ROWS,
    candidate: { pageOrigin: PAGE, syncOrigin: SYNC },
    correctness: { incorrectSamples: 0, tablesMovedDuringColdSamples: [] },
    ...result,
  },
  dockerEvents: { recorded: true, otherContainerEvents: 0, disturbed: [] },
  ...extra,
});

/**
 * A run directory holding `cold` samples of the given paints, one engaged
 * preparation, reference pass and realtime session, and a summary whose every
 * check held unless `correctness` says otherwise.
 */
function run(
  root: string,
  name: string,
  paints: readonly (number | "INVALID_RUN" | "FAIL")[],
  correctness: object = {
    incorrectSamples: 0,
    tablesMovedDuringColdSamples: [],
  },
  rate = 220,
): string {
  const directory = join(root, name);
  const samples = join(directory, "samples");
  mkdirSync(samples, { recursive: true });
  paints.forEach((paint, n) => {
    const verdict = typeof paint === "number" ? "PASS" : paint;
    write(samples, `cold-${String(n)}.json`, {
      kind: "cold",
      n,
      verdict,
      invalid: paint === "INVALID_RUN" ? ["the host slept"] : [],
      complete_stable_paint_ms: typeof paint === "number" ? paint : null,
      milestones: { readyAt: 100 },
      network: {
        byRequest: [
          { url: `${PAGE}/`, state: "finished", protocol: "h2" },
          { url: `${SYNC}/plan`, state: "finished", protocol: "h2" },
        ],
        webSockets: [{ url: "wss://127.0.0.1:45615/live" }],
      },
      storedRows: { hit: true },
      query: { verdict: "PASS", query_ms: 20 + n, invalid: [] },
      group: { verdict: "PASS", group_ms: 10 + n, invalid: [] },
    });
  });
  write(samples, "prepare-0.json", {
    verdict: "PASS",
    complete_set_ms: 9000,
    rows: ROWS,
  });
  write(samples, "reference-0.json", {
    oracle: {
      tables: [
        { pageRows: 70, differenceCount: 0 },
        { pageRows: 30, differenceCount: 0 },
      ],
    },
  });
  write(samples, "realtime-0.json", {
    engagement: { publications: 2400 },
    load: { transactionsPerSecond: rate },
  });
  write(directory, "summary.json", summary({ correctness }));
  return directory;
}

const VM = {
  before: { freeKib: 9_000_000, kills: 3 },
  after: { freeKib: 8_900_000, kills: 3 },
  lowestFreeKib: 8_800_000,
};

const block = (arm: "A" | "B", directory: string): Block => ({
  arm,
  run: directory,
  exit: 0,
  log: `${directory}.log`,
  seconds: 300,
  loadBefore: [2, 2, 2],
  loadAfter: [2.5, 2, 2],
  vm: VM,
});

const arms = [
  {
    name: "A" as const,
    worktree: "a",
    arguments: [],
    image: `sha256:${"a".repeat(64)}`,
  },
  {
    name: "B" as const,
    worktree: "b",
    arguments: ["--plant-delay", "55"],
    image: `sha256:${"b".repeat(64)}`,
  },
];

const around = (centre: number, spread: readonly number[]) =>
  spread.map((offset) => centre + offset);
const SPREAD = [-30, -12, -4, 0, 3, 9, 17, 35];

test("the A/B parses its arms and refuses what it sets itself", () => {
  const options = parseAbArguments([
    "--",
    "--metric",
    "M2",
    "--candidate",
    "candidates/calque.ts",
    "--b-args",
    "--plant-delay 55",
    "--samples",
    "4",
  ]);
  assert.equal(options.metric, "M2");
  assert.equal(options.candidate, "candidates/calque.ts");
  assert.deepEqual(options.aArguments, []);
  assert.deepEqual(options.bArguments, ["--plant-delay", "55"]);
  assert.equal(options.blocks, 4);
  assert.equal(options.a, options.b);
  assert.throws(() => parseAbArguments(["--metric", "M9"]), /usage/u);
  assert.throws(() => parseAbArguments(["--blocks", "4"]), /usage/u);
  assert.throws(() => parseAbArguments(["--metric", "M2"]), /usage/u);
  const m2 = ["--metric", "M2", "--candidate", "c.ts"];
  assert.throws(() => parseAbArguments([...m2, "--blocks", "3"]), /even/u);
  assert.throws(() => parseAbArguments([...m2, "--samples", "31"]), /1 to 30/u);
  assert.throws(
    () => parseAbArguments([...m2, "--a-args", "--judged 2"]),
    /sets --judged itself/u,
  );
  assert.equal(parseAbArguments(["--judge", "ab.json"]).metric, null);
});

test("the blocks run A B B A, and again for each further four", () => {
  assert.deepEqual(
    Array.from({ length: 8 }, (_, k) => armOf(k)).join(""),
    "ABBAABBA",
  );
  assert.deepEqual(
    Array.from({ length: 2 }, (_, k) => armOf(k)).join(""),
    "AB",
  );
});

test("unjudged pages are read by digest unless an arm names its oracle", () => {
  const plain = blockArguments("M2", 4, []);
  assert.equal(plain[plain.indexOf("--oracle") + 1], "digest");
  const own = blockArguments("M2", 4, ["--oracle", "full"]);
  assert.equal(own.filter((word) => word === "--oracle").length, 1);
  assert.equal(own[own.indexOf("--oracle") + 1], "full");
});

test("a block's planned counts are the bench's", () => {
  assert.deepEqual(plannedCounts(blockArguments("M2", 8, [])), {
    cold: 8,
    probes: 1,
    preparations: 1,
    returning: false,
  });
  assert.deepEqual(plannedCounts(blockArguments("M4", 30, [])), {
    cold: 0,
    probes: 30,
    preparations: 1,
    returning: false,
  });
  assert.deepEqual(plannedCounts(blockArguments("M1", 6, [])), {
    cold: 1,
    probes: 1,
    preparations: 6,
    returning: false,
  });
  assert.equal(plannedCounts(blockArguments("M3", 4, [])).returning, true);
});

test("M3 re-cuts every 15 s unless an arm sets its own interval", () => {
  const m3 = blockArguments("M3", 4, []);
  assert.equal(m3[m3.indexOf("--recut-min-interval") + 1], "15");
  const own = blockArguments("M3", 4, ["--recut-min-interval", "60"]);
  assert.equal(own.filter((word) => word === "--recut-min-interval").length, 1);
  assert.equal(own[own.indexOf("--recut-min-interval") + 1], "60");
  assert.ok(!blockArguments("M2", 4, []).includes("--recut-min-interval"));
  assert.ok(blockArguments("M2", 4, ["--oracle", "full"]).includes("full"));
});

test("medians and the nearest rank are the comparisons' own", () => {
  assert.equal(median([3, 1, 2]), 2);
  assert.equal(median([4, 1, 3, 2]), 2.5);
  assert.equal(median([]), null);
  assert.equal(percentile([1, 2, 3, 4, 5, 6, 7, 8, 9, 10], 95), 10);
  assert.equal(percentile([1, 2, 3, 4, 5, 6, 7, 8, 9, 10], 50), 5);
});

test("an arm against itself is not distinguishable, and a planted 5% is", () => {
  const a = [around(1100, SPREAD), around(1104, SPREAD)];
  const same = compareBlocks(a, [around(1102, SPREAD), around(1098, SPREAD)]);
  assert.equal(same.reading, "not distinguishable");
  const planted = compareBlocks(a, [
    around(1155, SPREAD),
    around(1157, SPREAD),
  ]);
  assert.equal(planted.reading, "slower");
  assert.ok(planted.d !== null && planted.d > planted.e);
  const quicker = compareBlocks(a, [
    around(1045, SPREAD),
    around(1047, SPREAD),
  ]);
  assert.equal(quicker.reading, "faster");
});

test("the error bar holds the widest range of block medians", () => {
  const reading = compareBlocks(
    [around(1000, SPREAD), around(1100, SPREAD)],
    [around(1060, SPREAD), around(1070, SPREAD)],
  );
  assert.ok(reading.e >= 100);
  assert.equal(reading.reading, "not distinguishable");
});

test("a median past every PASS is +inf and reads slower", () => {
  const a = [around(1100, SPREAD)];
  const b = [[Infinity, Infinity, Infinity, Infinity, Infinity, 1, 2, 3]];
  assert.equal(compareBlocks(a, b).reading, "slower");
  assert.equal(compareBlocks(b, a).reading, "faster");
  assert.equal(compareBlocks(b, b).reading, "neither has a number");
});

test("the samples of each metric come from the run's own files", () => {
  const root = mkdtempSync(join(tmpdir(), "bench-ab-"));
  const directory = run(root, "r", [1000, "FAIL", 1002, 1003]);
  // A retake past the judged samples is not read.
  assert.deepEqual(
    metricSamples(directory, "M2", 3).map((sample) => sample.value),
    [1000, Infinity, 1002],
  );
  assert.deepEqual(
    metricSamples(directory, "M5a", 3).map((sample) => sample.value),
    [20, 21, 22],
  );
  assert.deepEqual(
    metricSamples(directory, "M5b", 3).map((sample) => sample.value),
    [10, 11, 12],
  );
  writeFileSync(
    join(directory, "samples", "probe-0.json"),
    JSON.stringify({
      verdict: "PASS",
      warmup: true,
      commit_to_stable_paint_ms: 1,
    }),
  );
  writeFileSync(
    join(directory, "samples", "probe-1.json"),
    JSON.stringify({ verdict: "PASS", commit_to_stable_paint_ms: 29 }),
  );
  assert.deepEqual(
    metricSamples(directory, "M4", 1).map((sample) => sample.value),
    [29],
  );
  writeFileSync(
    join(directory, "samples", "prepare-0.json"),
    JSON.stringify({
      verdict: "PASS",
      complete_set_ms: 8800,
      first_complete_set_ms: 4100,
    }),
  );
  writeFileSync(
    join(directory, "samples", "prepare-1.json"),
    JSON.stringify({
      verdict: "PASS",
      complete_set_ms: 8900,
      first_is_final: true,
    }),
  );
  writeFileSync(
    join(directory, "samples", "prepare-2.json"),
    JSON.stringify({ verdict: "PASS", complete_set_ms: 1 }),
  );
  assert.deepEqual(
    metricSamples(directory, "M1", 2).map((sample) => sample.value),
    [8800, 8900],
  );
  // A first read that found the final artifacts reads its complete set.
  assert.deepEqual(
    metricSamples(directory, "M1first", 2).map((sample) => sample.value),
    [4100, 8900],
  );
});

test("an arm that read no first complete set has no M1first", () => {
  const root = mkdtempSync(join(tmpdir(), "bench-ab-"));
  const prepared = (name: string, first: boolean) => {
    const directory = run(root, name, [1000]);
    writeFileSync(
      join(directory, "samples", "prepare-0.json"),
      JSON.stringify({
        verdict: "PASS",
        complete_set_ms: 9000,
        rows: ROWS,
        ...(first ? { first_complete_set_ms: 750, first_rows: ROWS } : {}),
      }),
    );
    return directory;
  };
  const text = judgeAb(
    {
      metric: "M1",
      samples: 1,
      arms,
      blocks: [
        block("A", prepared("a", false)),
        block("B", prepared("b", true)),
      ],
    },
    "M1first",
  );
  assert.match(
    text,
    /NOT A RESULT \(block 1: it read no first complete set\)/u,
  );
  assert.match(text, /no reading, an arm has no result/u);
});

test("a block's checks read as the comparisons' judge reads them", () => {
  const root = mkdtempSync(join(tmpdir(), "bench-ab-"));
  assert.equal(blockFailure(run(root, "held", [1])), null);
  assert.equal(
    blockFailure(run(root, "wrong", [1], { incorrectSamples: 1 })),
    "an INCORRECT sample",
  );
  assert.equal(
    blockFailure(
      run(root, "moved", [1], { tablesMovedDuringColdSamples: ["events"] }),
    ),
    "moved digests: events",
  );
  assert.equal(
    blockFailure(run(root, "final", [1], { finalOracle: { passed: false } })),
    "the final oracle failed",
  );
  assert.equal(blockFailure(join(root, "absent")), "no summary.json");
  const unshaped = run(root, "unshaped", [1]);
  writeFileSync(
    join(unshaped, "summary.json"),
    JSON.stringify({
      result: {
        correctness: { incorrectSamples: 0 },
        shaping: { shaped: false },
      },
    }),
  );
  assert.equal(blockFailure(unshaped), "the shaper's checks did not hold");
  const http1 = run(root, "http1", [1]);
  writeFileSync(
    join(http1, "summary.json"),
    JSON.stringify({
      result: {
        correctness: { incorrectSamples: 0 },
        edgeProtocol: { h2: false, reason: "http/1.1" },
      },
    }),
  );
  assert.equal(blockFailure(http1), "the edge protocol check: http/1.1");
});

test("a sample the run never wrote counts as a DNC", () => {
  const root = mkdtempSync(join(tmpdir(), "bench-ab-"));
  const short = run(root, "short", [1000, 1001]);
  assert.deepEqual(
    metricSamples(short, "M2", 4).map((sample) => [
      sample.value,
      sample.verdict,
    ]),
    [
      [1000, "PASS"],
      [1001, "PASS"],
      [Infinity, "DNC"],
      [Infinity, "DNC"],
    ],
  );
  assert.equal(metricSamples(short, "M2", 1).length, 1);
});

test("the read-out labels its scope and refuses a reading over a failed block", () => {
  const root = mkdtempSync(join(tmpdir(), "bench-ab-"));
  const blocks = [
    block("A", run(root, "a1", around(1100, SPREAD))),
    block("B", run(root, "b1", around(1156, SPREAD))),
    block("A", run(root, "a2", around(1102, SPREAD))),
    block("B", run(root, "b2", around(1157, SPREAD))),
  ];
  const text = judgeAb({ metric: "M2", samples: 8, arms, blocks });
  assert.match(text, /Directional, same host/u);
  assert.match(text, /not a comparison's verdict/u);
  assert.match(text, /B is slower on this host/u);
  assert.match(text, /checks held; n 8 not PASS 0/u);
  assert.match(text, /B: .* runs --network shaped:100\/30 .*--plant-delay 55/u);

  const failed = judgeAb({
    metric: "M2",
    samples: 8,
    arms,
    blocks: [
      ...blocks.slice(0, 3),
      block(
        "B",
        run(root, "b3", around(1157, SPREAD), { incorrectSamples: 1 }),
      ),
    ],
  });
  assert.match(failed, /NOT A RESULT \(block 4: an INCORRECT sample\)/u);
  assert.match(failed, /no reading, an arm has no result/u);

  const invalid = judgeAb({
    metric: "M2",
    samples: 8,
    arms,
    blocks: [
      ...blocks.slice(0, 3),
      block(
        "B",
        run(root, "b4", [
          1156,
          1157,
          "INVALID_RUN",
          "INVALID_RUN",
          1160,
          1158,
          1155,
          1159,
        ]),
      ),
    ],
  });
  assert.match(invalid, /2 samples INVALID_RUN for the instrument/u);

  const lost = judgeAb({
    metric: "M2",
    samples: 8,
    arms,
    blocks: [...blocks.slice(0, 3), { ...block("B", ""), run: null, exit: 1 }],
  });
  assert.match(lost, /block 4 has no run/u);
});

test("the read-out gives no reading when the arms served the sync server at different places", () => {
  const root = mkdtempSync(join(tmpdir(), "bench-ab-"));
  const at = (name: string, paints: readonly number[], edge: object | null) => {
    const directory = run(root, name, paints);
    write(
      directory,
      "summary.json",
      summary({}, { plan: edge === null ? {} : { edge } }),
    );
    return directory;
  };
  let blocksRead = 0;
  const page = { syncEncode: false, sameOrigin: true };
  const own = { syncEncode: false };
  const blocks = (a: object | null, b: object | null) => [
    block("A", at(`a1-${String(blocksRead)}`, around(1100, SPREAD), a)),
    block("B", at(`b1-${String(blocksRead)}`, around(1156, SPREAD), b)),
    block("A", at(`a2-${String(blocksRead)}`, around(1102, SPREAD), a)),
    block("B", at(`b2-${String(blocksRead++)}`, around(1157, SPREAD), b)),
  ];
  const mixed = judgeAb({
    metric: "M2",
    samples: 8,
    arms,
    blocks: blocks(own, page),
  });
  assert.match(
    mixed,
    /no reading, the arms served the sync server at different places their arguments do not ask for \(A: its own origin, B: the page's origin\)/u,
  );
  assert.doesNotMatch(mixed, /B is slower/u);
  assert.match(
    judgeAb({ metric: "M2", samples: 8, arms, blocks: blocks(page, null) }),
    /\(A: the page's origin, B: no edge\)/u,
  );
  assert.match(
    judgeAb({ metric: "M2", samples: 8, arms, blocks: blocks(page, page) }),
    /B is slower on this host/u,
  );
  // An A/B whose arguments ask for the difference is read.
  const asked = judgeAb({
    metric: "M2",
    samples: 8,
    arms: arms.map((arm) =>
      arm.name === "A" ? { ...arm, arguments: ["--own-origin"] } : arm,
    ),
    blocks: blocks(own, page),
  });
  assert.match(
    asked,
    /different places, as their arguments ask \(A: its own origin, B: the page's origin\)/u,
  );
  assert.match(asked, /B is slower on this host/u);
});

/** A run whose summary records `dockerEvents` and, where given, a shaper failure. */
function withEvents(
  root: string,
  name: string,
  paints: readonly number[],
  dockerEvents: object,
  result: object = {},
): string {
  const directory = run(root, name, paints);
  write(directory, "summary.json", summary(result, { dockerEvents }));
  return directory;
}

const DISTURBED = {
  recorded: true,
  otherContainerEvents: 3,
  disturbed: [
    {
      sample: "cold-2",
      events: [{ atMs: 1, action: "die", container: "other 0123456789ab" }],
    },
    {
      sample: "probe-1",
      events: [{ atMs: 2, action: "start", container: "other 0123456789ab" }],
    },
  ],
};
const UNREAD = { recorded: false, failure: "docker events exited 1" };

test("a block another container disturbed runs once more and is read in its place", () => {
  const root = mkdtempSync(join(tmpdir(), "bench-ab-"));
  const argv = blockArguments("M2", 8, []);
  const a1 = withEvents(root, "a1", around(1400, SPREAD), DISTURBED);
  assert.equal(
    rerunReason(block("A", a1), "M2", argv),
    "another container disturbed cold-2",
  );
  assert.equal(
    rerunReason(block("A", a1), "M4", blockArguments("M4", 1, [])),
    "another container disturbed probe-1",
  );
  assert.equal(
    rerunReason(block("A", a1), "M1", blockArguments("M1", 1, [])),
    null,
  );
  const wrong = run(root, "wrong", around(1, SPREAD), { incorrectSamples: 1 });
  write(
    wrong,
    "summary.json",
    summary(
      { correctness: { incorrectSamples: 1 } },
      { dockerEvents: DISTURBED },
    ),
  );
  assert.equal(rerunReason(block("A", wrong), "M2", argv), null);
  const unshaped = withEvents(root, "unshaped", around(1, SPREAD), DISTURBED, {
    shapingFailure: "no qdisc",
  });
  assert.equal(rerunReason(block("A", unshaped), "M2", argv), null);
  assert.equal(
    rerunReason(block("A", run(root, "quiet", around(1, SPREAD))), "M2", argv),
    null,
  );
  assert.equal(rerunReason({ ...block("A", ""), run: null }, "M2", argv), null);

  const text = judgeAb({
    metric: "M2",
    samples: 8,
    arms,
    blocks: [
      block("A", a1),
      block("B", run(root, "b1", around(1156, SPREAD))),
      block("B", run(root, "b2", around(1157, SPREAD))),
      block("A", run(root, "a2", around(1102, SPREAD))),
      { ...block("A", run(root, "a3", around(1100, SPREAD))), replaces: 1 },
    ],
  });
  assert.match(
    text,
    /block 1 A .*: a1 another container disturbed cold-2; read as block 5/u,
  );
  assert.match(text, /other containers in its samples: cold-2 die/u);
  assert.match(text, /block 5 A \(block 1 again\) .*: a3 exit 0 checks held/u);
  assert.match(text, /^A n 16 /mu);
  assert.match(text, /B is slower on this host/u);

  // A disturbed run again is read as it ran.
  const twice = judgeAb({
    metric: "M2",
    samples: 8,
    arms,
    blocks: [
      block("A", a1),
      block("B", run(root, "b3", around(1156, SPREAD))),
      {
        ...block("A", withEvents(root, "a4", around(1100, SPREAD), DISTURBED)),
        replaces: 1,
      },
    ],
  });
  assert.match(twice, /block 3 A \(block 1 again\) .*: a4 exit 0 checks held/u);
  assert.match(twice, /B against A at the median/u);

  // One that never ran again is no result.
  const pending = judgeAb({
    metric: "M2",
    samples: 8,
    arms,
    blocks: [block("A", a1), block("B", run(root, "b4", around(1156, SPREAD)))],
  });
  assert.match(
    pending,
    /NOT A RESULT \(block 1: another container disturbed cold-2, and it has not run again\)/u,
  );
});

test("a block whose container events went unread runs once more, and no result if they go unread again", () => {
  const root = mkdtempSync(join(tmpdir(), "bench-ab-"));
  const argv = blockArguments("M2", 8, []);
  const unread = withEvents(root, "unread", around(1100, SPREAD), UNREAD);
  assert.equal(
    rerunReason(block("A", unread), "M2", argv),
    "its container events went unread (docker events exited 1)",
  );
  const bare = run(root, "bare", around(1100, SPREAD));
  write(bare, "summary.json", { ...summary(), dockerEvents: undefined });
  assert.equal(
    rerunReason(block("A", bare), "M2", argv),
    "its container events went unread (no record)",
  );
  const b1 = block("B", run(root, "b1", around(1156, SPREAD)));
  const read = judgeAb({
    metric: "M2",
    samples: 8,
    arms,
    blocks: [
      block("A", unread),
      b1,
      { ...block("A", run(root, "a2", around(1100, SPREAD))), replaces: 1 },
    ],
  });
  assert.match(
    read,
    /block 1 A .*: unread its container events went unread \(docker events exited 1\); read as block 3/u,
  );
  assert.match(read, /B against A at the median/u);
  const again = judgeAb({
    metric: "M2",
    samples: 8,
    arms,
    blocks: [
      block("A", unread),
      b1,
      {
        ...block("A", withEvents(root, "a3", around(1100, SPREAD), UNREAD)),
        replaces: 1,
      },
    ],
  });
  assert.match(
    again,
    /NOT A RESULT \(block 3: on its run again, its container events went unread \(docker events exited 1\)\)/u,
  );
  assert.match(again, /no reading, an arm has no result/u);
});

test("a block a host network change disturbed runs once more, and unread changes rerun nothing", () => {
  const root = mkdtempSync(join(tmpdir(), "bench-ab-"));
  const argv = blockArguments("M2", 8, []);
  const withChanges = (name: string, networkChanges: object) => {
    const directory = run(root, name, around(1100, SPREAD));
    write(directory, "summary.json", summary({}, { networkChanges }));
    return directory;
  };
  const changed = withChanges("changed", {
    recorded: true,
    changes: 4,
    disturbed: [
      { sample: "cold-3", changes: [1, 2] },
      { sample: "probe-4", changes: [3] },
    ],
  });
  assert.equal(
    rerunReason(block("A", changed), "M2", argv),
    "a network change disturbed cold-3",
  );
  assert.equal(
    rerunReason(block("A", changed), "M4", blockArguments("M4", 1, [])),
    "a network change disturbed probe-4",
  );
  // M5 reads the same visits, but times queries over rows already in the page.
  assert.equal(rerunReason(block("A", changed), "M5a", argv), null);
  const unread = withChanges("unread", {
    recorded: false,
    failure:
      "network changes are read from macOS's unified log, and this host runs linux",
  });
  assert.equal(rerunReason(block("A", unread), "M2", argv), null);
  const quiet = withChanges("quiet", {
    recorded: true,
    changes: 2,
    disturbed: [],
  });
  const text = judgeAb({
    metric: "M2",
    samples: 8,
    arms,
    blocks: [
      block("A", changed),
      block("B", unread),
      block("A", quiet),
      { ...block("A", run(root, "again", around(1100, SPREAD))), replaces: 1 },
    ],
  });
  assert.match(
    text,
    /block 1 A .*: changed a network change disturbed cold-3; read as block 4/u,
  );
  assert.match(text, /network changes in its samples: cold-3/u);
  assert.match(text, /network changes unread \(.*this host runs linux\)/u);
  assert.match(text, /no network change in its samples \(2 in the run\)/u);
  assert.match(text, /network changes unread \(no record\)/u);
});

test("an M4 block whose writer missed 200 transactions a second runs once more, and no result if it misses again", () => {
  const root = mkdtempSync(join(tmpdir(), "bench-ab-"));
  const probes = (name: string, rate: number) => {
    const directory = run(root, name, [], undefined, rate);
    SPREAD.forEach((offset, n) => {
      write(join(directory, "samples"), `probe-${String(n)}.json`, {
        verdict: "PASS",
        commit_to_stable_paint_ms: 30 + offset / 10,
      });
    });
    return directory;
  };
  const argv = blockArguments("M4", 8, []);
  const starved = block("B", probes("starved", 183.6));
  assert.equal(
    rerunReason(starved, "M4", argv),
    "its writer ran 183.6 transactions a second, under 200",
  );
  // The rate gates M4 only.
  assert.equal(
    rerunReason(
      block("B", run(root, "m2", around(1, SPREAD), undefined, 183.6)),
      "M2",
      blockArguments("M2", 8, []),
    ),
    null,
  );
  const a1 = block("A", probes("a1", 220));
  const a2 = block("A", probes("a2", 220));
  const b2 = block("B", probes("b2", 219));
  const record = (blocks: Block[]) =>
    judgeAb({ metric: "M4", samples: 8, arms, blocks });
  const recovered = record([
    a1,
    starved,
    b2,
    a2,
    { ...block("B", probes("b3", 221)), replaces: 2 },
  ]);
  assert.match(
    recovered,
    /block 2 B .*: starved its writer ran 183\.6 transactions a second, under 200; read as block 5/u,
  );
  assert.match(recovered, /writer 221\.0 tx\/s/u);
  assert.match(recovered, /B against A at the median/u);
  const twice = record([
    a1,
    starved,
    b2,
    a2,
    { ...block("B", probes("b4", 190)), replaces: 2 },
  ]);
  assert.match(
    twice,
    /NOT A RESULT \(block 5: on its run again, its writer ran 190\.0 transactions a second, under 200\)/u,
  );
  const slow = record([
    a1,
    block("B", probes("b5", 201)),
    block("B", probes("b6", 202)),
    { ...a2, run: probes("a3", 300) },
  ]);
  assert.match(
    slow,
    /B n 16 .*NOT A RESULT \(its mean writer rate 201\.5 tx\/s is under 0\.9 of A's 260\.0\)/u,
  );
});

test("the Docker VM's readings are read as the comparisons' judge reads host.tsv", () => {
  assert.deepEqual(
    parseVmReading(
      "/dev/vda1 61202244 40000000 21202244 66% /var/lib/docker\noom_kill 3\n",
    ),
    { freeKib: 21202244, kills: 3 },
  );
  assert.equal(parseVmReading("oom_kill 3\n"), null);
  assert.equal(parseVmReading(""), null);
  assert.equal(vmLoss(VM), null);
  assert.equal(vmLoss(undefined), "the Docker VM's readings are missing");
  assert.equal(
    vmLoss({ ...VM, after: null }),
    "the Docker VM's readings are missing",
  );
  assert.equal(
    vmLoss({ ...VM, after: { freeKib: 8_900_000, kills: 4 } }),
    "the Docker VM killed a process for memory (3 to 4)",
  );
  assert.equal(
    vmLoss({ ...VM, lowestFreeKib: 2_000_000 }),
    "the Docker VM had 2000000 KiB free",
  );
  const root = mkdtempSync(join(tmpdir(), "bench-ab-"));
  const text = judgeAb({
    metric: "M2",
    samples: 8,
    arms,
    blocks: [
      block("A", run(root, "a1", around(1100, SPREAD))),
      {
        ...block("B", run(root, "b1", around(1100, SPREAD))),
        vm: { ...VM, lowestFreeKib: 1_000_000 },
      },
    ],
  });
  assert.match(
    text,
    /NOT A RESULT \(block 2: the Docker VM had 1000000 KiB free\)/u,
  );
});

test("the comparisons' engagement clauses for calque hold a block to its regime", () => {
  const root = mkdtempSync(join(tmpdir(), "bench-ab-"));
  const m2 = blockArguments("M2", 2, []);
  assert.deepEqual(engagementMissed(run(root, "held", [1, 2]), m2), []);
  assert.deepEqual(engagementMissed(run(root, "short", [1]), m2), [
    "1 of 2 judged cold samples recorded",
  ]);

  const broken = run(root, "broken", [1, 2]);
  const samples = join(broken, "samples");
  write(samples, "reference-0.json", {
    oracle: { tables: [{ pageRows: 70, differenceCount: 1 }] },
  });
  write(samples, "cold-1.json", {
    verdict: "PASS",
    complete_stable_paint_ms: 2,
    milestones: { readyAt: null },
    network: {
      byRequest: [
        { url: "https://elsewhere.test/x", state: "finished" },
        { url: `${SYNC}/plan`, state: "finished", protocol: "http/1.1" },
      ],
      webSockets: [{ url: "wss://elsewhere.test/live" }],
    },
    sharedWorkers: { failure: "the shared worker never started" },
    storedRows: { hit: false },
  });
  write(samples, "realtime-0.json", {
    engagement: { publications: 0 },
    load: { transactionsPerSecond: 220 },
  });
  write(samples, "prepare-0.json", {
    verdict: "PASS",
    rows: { issues: 70 },
    first_rows: { issues: 1 },
  });
  write(
    broken,
    "summary.json",
    summary({}, { plan: { edge: { syncEncode: true } } }),
  );
  assert.deepEqual(engagementMissed(broken, blockArguments("M3", 2, [])), [
    "the reference pass's O3 held 70 rows, not 100",
    "a judged sample recorded no coldLoad.readyAt",
    "cold-1 requested https://elsewhere.test, outside the edge",
    "cold-1's WebSocket went to https://elsewhere.test, outside the edge",
    "cold-1: the shared worker never started",
    "the page's publications rose by 0 over the session, under 1",
    "preparation 0's reader counted 70 rows",
    "preparation 0's reader counted 1 rows in the first complete set",
    "the edge record's syncEncode is true",
    "cold-1 did not open its stored copy",
  ]);
  write(samples, "cold-1.json", {
    verdict: "PASS",
    milestones: { readyAt: 1 },
    network: {
      byRequest: [
        { url: `${SYNC}/plan`, state: "finished", protocol: "http/1.1" },
      ],
    },
  });
  assert.ok(
    engagementMissed(broken, m2).includes(
      "cold-1's sync request went over http/1.1",
    ),
  );

  // With calque under the page's origin it is a path on that origin, so the
  // clauses read its base URL, not its origin.
  const same = run(root, "same-origin", [1, 2]);
  const calque = `${PAGE}/_calque`;
  write(
    same,
    "summary.json",
    summary({
      candidate: { pageOrigin: PAGE, syncOrigin: PAGE, syncBase: calque },
    }),
  );
  for (const name of ["cold-0.json", "cold-1.json"])
    write(join(same, "samples"), name, {
      verdict: "PASS",
      milestones: { readyAt: 1 },
      network: {
        byRequest: [
          { url: `${PAGE}/`, state: "finished", protocol: "http/1.1" },
          { url: `${calque}/v1/bootstrap`, state: "finished", protocol: "h2" },
        ],
        webSockets: [{ url: "wss://127.0.0.1:45601/_calque/live" }],
      },
      storedRows: { hit: true },
    });
  assert.deepEqual(engagementMissed(same, m2), []);
  write(join(same, "samples"), "cold-0.json", {
    verdict: "PASS",
    milestones: { readyAt: 1 },
    network: {
      byRequest: [
        {
          url: `${calque}/v1/bootstrap`,
          state: "finished",
          protocol: "http/1.1",
        },
      ],
      webSockets: [{ url: "wss://127.0.0.1:45601/live" }],
    },
    storedRows: { hit: true },
  });
  assert.deepEqual(engagementMissed(same, m2), [
    "cold-0's sync request went over http/1.1",
    "cold-0's WebSocket went to https://127.0.0.1:45601, outside the edge",
  ]);

  const text = judgeAb({
    metric: "M2",
    samples: 2,
    arms,
    blocks: [block("A", run(root, "a", [1, 2])), block("B", broken)],
  });
  assert.match(
    text,
    /NOT A RESULT \(block 2: engagement: the reference pass's O3 held 70 rows, not 100; /u,
  );
});
