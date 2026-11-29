/**
 * How long a text predicate runs between two of its slice points, and how
 * long a step lasts under the worker's 8 ms deadline: over 100,000 titles
 * drawn as the incident example's are, held as `utf8` and as `dict`, and over
 * 512 values of 64 KiB. Run with
 * `pnpm --filter @calque/core measure --testNamePattern "text predicate"`.
 * Timings are query-kernel diagnostics on the host that ran them, never
 * browser, cold-load or stable-paint evidence.
 */
import os from "node:os";

import { expect, test } from "vitest";

import {
  openDirectColumnarArtifact,
  type DirectColumnarSchema,
} from "./artifact.js";
import { encodeArtifact } from "./artifact.fixture.js";
import { OverlayEngine, artifactBase } from "./overlay.js";
import {
  ColumnarQueryEngine,
  MAX_QUERY_RESULT_BYTES,
  MAX_QUERY_RESULT_ROWS,
  configureQueryMeasurement,
  type QueryPredicate,
  type QuerySpecification,
} from "./query.js";

const TITLES = 100_000;
const LONG_VALUES = 512;
const LONG_BYTES = 64 * 1024;
/** The worker's `QUERY_SLICE_MS`. */
const DEADLINE_MS = 8;
const SAMPLES = 7;

const SCHEMA: DirectColumnarSchema = {
  format: "calque-direct-columnar",
  version: 4,
  tables: [
    {
      name: "t",
      primaryKey: ["id"],
      columns: [
        { name: "id", type: "int64", nullable: false },
        { name: "text", type: "utf8", nullable: true },
        { name: "dict", type: "dict", nullable: true },
      ],
    },
  ],
};
const COLUMNS = ["id", "text", "dict"];

/** mulberry32, so the fixture replays. */
function generator(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let value = state;
    value = Math.imul(value ^ (value >>> 15), value | 1);
    value ^= value + Math.imul(value ^ (value >>> 7), value | 61);
    return ((value ^ (value >>> 14)) >>> 0) / 2 ** 32;
  };
}

/**
 * Words of one to four syllables, the frequent ones short, and titles of 20
 * to 120 bytes of them, a fifth capitalized: the incident example's prose.
 */
function titles(random: () => number): string[] {
  const onsets = [
    "",
    ..."b c d f g h k l m n p r s t v w ch sh th st tr".split(" "),
  ];
  const nuclei = ["a", "e", "i", "o", "u", "ea", "ou"];
  const codas = ["", "n", "r", "s", "t", "l", "nd", "st"];
  const pick = <T>(values: readonly T[]): T =>
    values[Math.floor(random() * values.length)] as T;
  const vocabulary = Array.from({ length: 5_000 }, () =>
    Array.from(
      { length: 1 + Math.floor(random() * 4) },
      () => pick(onsets) + pick(nuclei) + pick(codas),
    ).join(""),
  ).sort((left, right) => left.length - right.length);
  const word = () =>
    vocabulary[Math.floor(vocabulary.length * random() ** 3)] ?? "";
  return Array.from({ length: TITLES }, (_unused, index) => {
    const bytes = 20 + Math.floor(random() * 101);
    let title = word();
    while (title.length < bytes) title += ` ${word()}`;
    title = title.slice(0, bytes);
    return index % 5 === 0
      ? title.replace(/\b\w/gu, (letter) => letter.toUpperCase())
      : title;
  });
}

function longValues(random: () => number): string[] {
  const alphabet = "abcdefghij klmnopqrst Ünïcödé ";
  return Array.from({ length: LONG_VALUES }, () => {
    let value = "";
    while (value.length < LONG_BYTES / 2)
      value += alphabet[Math.floor(random() * alphabet.length)];
    return value;
  });
}

async function engineOver(
  values: readonly string[],
  blockFilter: boolean,
): Promise<ColumnarQueryEngine> {
  const encoded = encodeArtifact(
    SCHEMA,
    new Map([
      [
        "t",
        values.map((value, id) => ({
          id: BigInt(id),
          text: value,
          dict: value,
        })),
      ],
    ]),
  );
  const workspace = await openDirectColumnarArtifact(
    encoded.bytes.slice().buffer,
    {
      byteLength: encoded.byteLength,
      digest: encoded.digest,
      identity: encoded.identity,
      schema: SCHEMA,
    },
  );
  const engine = new ColumnarQueryEngine(
    new OverlayEngine([
      {
        name: "t",
        columns: COLUMNS,
        base: artifactBase(workspace.table("t"), COLUMNS),
        primaryKey: ["id"],
      },
    ]),
    { capacityBytes: 1 << 30 },
  );
  configureQueryMeasurement(engine, { blockFilter });
  return engine;
}

const count = (where: QueryPredicate): QuerySpecification => ({
  version: 1,
  from: { collection: "t", as: "t" },
  where,
  select: [{ kind: "aggregate", operator: "count", as: "rows" }],
});

const text = (
  column: string,
  operator: "contains" | "starts-with" | "ilike",
  needle: string,
  ignoreCase: boolean,
): QueryPredicate => ({
  kind: "text",
  operator,
  field: { source: "t", column },
  text: needle,
  ignoreCase,
});

const OPTIONS = {
  maxRows: MAX_QUERY_RESULT_ROWS,
  maxBytes: MAX_QUERY_RESULT_BYTES,
};

const round = (value: number) => Number(value.toFixed(2));

const median = (values: readonly number[]): number =>
  [...values].sort((left, right) => left - right)[
    Math.floor(values.length / 2)
  ] ?? Number.NaN;

/** One run pausing at every slice point, then one under the deadline. */
function slices(
  engine: ColumnarQueryEngine,
  specification: QuerySpecification,
) {
  const longest = (pause: (started: number) => () => boolean) => {
    const task = engine.start(specification, OPTIONS);
    let steps = 0;
    let max = 0;
    for (;;) {
      const started = performance.now();
      const completion = task.step(pause(started));
      max = Math.max(max, performance.now() - started);
      steps++;
      if (completion) return { steps, max, rows: completion.result.rows };
    }
  };
  const gaps = longest(() => () => true);
  const deadline = longest(
    (started) => () => performance.now() >= started + DEADLINE_MS,
  );
  expect(deadline.rows).toEqual(gaps.rows);
  return {
    gaps,
    deadline,
    whole: (() => {
      const started = performance.now();
      engine.query(specification, OPTIONS);
      return performance.now() - started;
    })(),
  };
}

test("text predicate slices over 100,000 titles and over 64 KiB values", async () => {
  const random = generator(0x7e47);
  const cases = [
    {
      values: titles(random),
      predicates: {
        "contains, a frequent word": (column: string) =>
          text(column, "contains", "ta", false),
        "contains ignoring case, absent": (column: string) =>
          text(column, "contains", "Zzqx", true),
        "starts-with ignoring case": (column: string) =>
          text(column, "starts-with", "St", true),
        "ilike of three segments": (column: string) =>
          text(column, "ilike", "%a%e_n%", true),
        "not contains": (column: string): QueryPredicate => ({
          kind: "not",
          predicate: text(column, "contains", "ou", false),
        }),
      },
      name: "100,000 titles",
    },
    {
      values: longValues(random),
      predicates: {
        "contains, absent": (column: string) =>
          text(column, "contains", "jihgf", false),
        "contains ignoring case over non-ASCII": (column: string) =>
          text(column, "contains", "ÜNÏ ÜNÏ", true),
        "ilike of three segments": (column: string) =>
          text(column, "ilike", "%abc%ÜN%xyz%", true),
      },
      name: "512 values of 64 KiB",
    },
  ];
  const report: Record<string, unknown> = {
    host: {
      cpu: os.cpus()[0]?.model,
      cores: os.availableParallelism(),
      load: os.loadavg().map((load) => Number(load.toFixed(2))),
      node: process.version,
      platform: `${os.platform()} ${os.release()}`,
    },
  };
  let worstGap = 0;
  for (const { values, predicates, name } of cases)
    for (const blockFilter of [true, false]) {
      const engine = await engineOver(values, blockFilter);
      for (const [label, predicate] of Object.entries(predicates))
        for (const column of ["text", "dict"]) {
          const runs = Array.from({ length: SAMPLES }, () =>
            slices(engine, count(predicate(column))),
          );
          const gaps = runs.map(({ gaps }) => gaps.max);
          const steps = runs.map(({ deadline }) => deadline.max);
          worstGap = Math.max(worstGap, median(gaps));
          report[
            `${name}, ${column}, ${blockFilter ? "blocks" : "rows"}, ${label}`
          ] = {
            rows: runs[0]?.gaps.rows[0]?.[0],
            wholeMedianMs: round(median(runs.map(({ whole }) => whole))),
            slicePoints: runs[0]?.gaps.steps,
            longestBetweenSlicePointsMs: {
              median: round(median(gaps)),
              max: round(Math.max(...gaps)),
            },
            longestStepUnderDeadlineMs: {
              median: round(median(steps)),
              max: round(Math.max(...steps)),
            },
          };
        }
    }
  console.log(JSON.stringify(report, null, 2));
  // A run's longest gap can hold a collection or a host stall; the median of
  // seven is the slice's own length.
  expect(worstGap).toBeLessThan(DEADLINE_MS);
});
