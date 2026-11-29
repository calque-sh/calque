/**
 * Text predicates over every encoding, overlay state and path, against the
 * reference: plain, negated, and among other leaves.
 */
import { describe, expect, test } from "vitest";

import {
  ColumnarQueryEngine,
  inspectQueryExecution,
  validateQuerySpecification,
  type QueryCompletion,
  type QueryPredicate,
  type QueryResult,
  type QuerySpecification,
  type QueryTask,
} from "./query.js";
import { referenceQuery } from "./query-reference.fixture.js";
import {
  OPTIONS,
  SCHEMAS,
  STATES,
  countAll,
  engineOver,
  eventFields,
  generator,
  overlayIn,
  overlayOf,
  pick,
  randomEncodedPredicate,
  randomPredicate,
  type FixtureRow,
} from "./query-scan.fixture.js";
import type { DirectColumnarSchema } from "./artifact.js";

const TEXT_COLUMNS = ["level", "tag", "note", "label", "project", "amount"];

const TEXTS = [
  "",
  "note",
  "NOTE-1",
  "note-1",
  "-1",
  "e",
  "é",
  "É",
  "érreur",
  "ÉRREUR",
  "\u0000",
  "warn\u0000",
  "\uFFFD",
  "\uD800",
  "x",
  "X",
  "\uFEFF",
  "x\uFEFF",
  "%",
  "_",
  "never-a-note",
];

const PATTERNS = [
  "",
  "%",
  "%%",
  "_",
  "__",
  "%_%",
  "note-1_",
  "NOTE-1%",
  "%E%",
  "%-1",
  "%ing",
  "%\u0000%",
  "\\%",
  "\\_%",
  "\\n%",
  "_rreur",
  "É%",
  "%r_ur",
  "%\uFFFD",
  "x\uFEFF",
  "\uFEFF%",
  "d%g",
];

const leaf = (
  operator: "contains" | "starts-with" | "ilike",
  column: string,
  text: string,
  ignoreCase: boolean,
): QueryPredicate => ({
  kind: "text",
  operator,
  field: { source: "event", column },
  text,
  ignoreCase,
});

const TEXT_PREDICATES: readonly QueryPredicate[] = TEXT_COLUMNS.flatMap(
  (column) => [
    ...TEXTS.flatMap((text) =>
      (["contains", "starts-with"] as const).flatMap((operator) =>
        [false, true].map((ignoreCase) =>
          leaf(operator, column, text, ignoreCase),
        ),
      ),
    ),
    ...PATTERNS.map((pattern) => leaf("ilike", column, pattern, true)),
  ],
);

function randomTextLeaf(random: () => number): QueryPredicate {
  const column = pick(random, TEXT_COLUMNS);
  const draw = random();
  if (draw < 0.3) return leaf("ilike", column, pick(random, PATTERNS), true);
  return leaf(
    draw < 0.65 ? "contains" : "starts-with",
    column,
    pick(random, TEXTS),
    random() < 0.5,
  );
}

/** Text leaves among the fixture's own predicates, NULL tests included. */
function randomMixedPredicate(
  random: () => number,
  depth: number,
): QueryPredicate {
  const draw = random();
  if (depth === 0 || draw < 0.25) return randomTextLeaf(random);
  if (draw < 0.35)
    return randomEncodedPredicate(random, Math.min(depth - 1, 1));
  if (draw < 0.45) return randomPredicate(random, Math.min(depth - 1, 1));
  if (draw < 0.55)
    return { kind: "not", predicate: randomMixedPredicate(random, depth - 1) };
  return {
    kind: draw < 0.8 ? "and" : "or",
    predicates: Array.from({ length: 2 + Math.floor(random() * 2) }, () =>
      randomMixedPredicate(random, depth - 1),
    ),
  };
}

const ids = (result: QueryResult) =>
  result.rows.map((row) => String(row[0])).join(",");

describe("text predicates", () => {
  test("every leaf and its not, over every overlay state, by blocks and by rows, as the reference decides", async () => {
    const random = generator(0x7e47);
    const predicates = [
      ...TEXT_PREDICATES,
      ...TEXT_PREDICATES.map((predicate): QueryPredicate => ({
        kind: "not",
        predicate,
      })),
      ...Array.from({ length: 48 }, () => randomMixedPredicate(random, 3)),
    ];
    for (const state of STATES) {
      const blockOverlay = await overlayIn(state);
      const rowOverlay = await overlayIn(state);
      const engines = [true, false].map((chunkPruning) => ({
        block: engineOver(blockOverlay, { chunkPruning }),
        row: engineOver(rowOverlay, { chunkPruning, blockFilter: false }),
      }));
      for (const where of predicates) {
        const rows: QuerySpecification = {
          version: 1,
          from: { collection: "events", as: "event" },
          where,
          select: eventFields("id"),
        };
        validateQuerySpecification(rows);
        const expected = ids(referenceQuery(blockOverlay, SCHEMAS, rows));
        const label = `${state}: ${JSON.stringify(
          where,
          (_key, value: unknown) =>
            typeof value === "bigint" ? `${String(value)}n` : value,
        )}`;
        for (const { block, row } of engines) {
          expect(ids(block.query(rows, OPTIONS)), label).toBe(expected);
          expect(ids(row.query(rows, OPTIONS)), label).toBe(expected);
          expect(inspectQueryExecution(block)).toEqual(
            inspectQueryExecution(row),
          );
        }
      }
    }
  }, 240_000);

  test("a text leaf over the base reads its bytes where they lie, a leading byte-order mark included", async () => {
    const engine = engineOver(await overlayIn("clean"));
    const materialized = (column: string): number => {
      engine.query(
        {
          version: 1,
          from: { collection: "events", as: "event" },
          where: leaf("contains", column, "e", true),
          select: [countAll],
        },
        OPTIONS,
      );
      return inspectQueryExecution(engine).materializedComparisons;
    };
    for (const column of ["level", "note", "tag", "label"])
      expect(materialized(column)).toBe(0);
  });

  test("a predicate the engine cannot run is refused at validation", () => {
    const spec = (where: unknown) => ({
      version: 1,
      from: { collection: "events", as: "event" },
      where,
      select: eventFields("id"),
    });
    const valid = leaf("contains", "note", "x", false);
    expect(() => validateQuerySpecification(spec(valid))).not.toThrow();
    for (const where of [
      leaf("ilike", "note", "x", false),
      leaf("ilike", "note", "x\\", true),
      leaf("ilike", "note", "\\\\\\", true),
      { ...valid, operator: "like" },
      { ...valid, text: 3 },
      { ...valid, ignoreCase: "yes" },
      { ...valid, extra: true },
      leaf("contains", "note", "é".repeat(513), false),
    ])
      expect(() => validateQuerySpecification(spec(where))).toThrow();
    expect(() =>
      validateQuerySpecification(
        spec(leaf("contains", "note", "é".repeat(512), false)),
      ),
    ).not.toThrow();
    expect(() =>
      validateQuerySpecification(spec(leaf("ilike", "note", "x\\\\", true))),
    ).not.toThrow();
  });
});

describe("text predicate slices", () => {
  const SCHEMA: DirectColumnarSchema = {
    format: "calque-direct-columnar",
    version: 4,
    tables: [
      {
        name: "events",
        primaryKey: ["id"],
        columns: [
          { name: "id", type: "int64", nullable: false },
          { name: "body", type: "utf8", nullable: true },
        ],
      },
    ],
  };
  const VALUE_BYTES = 64 * 1024;
  const ROWS = 64;

  function bodies(): ReadonlyMap<string, readonly FixtureRow[]> {
    return new Map([
      [
        "events",
        Array.from({ length: ROWS }, (_unused, id) => ({
          id: BigInt(id),
          body:
            id % 9 === 0
              ? null
              : "ab".repeat(VALUE_BYTES / 2 - 2) +
                (id % 5 === 0 ? "Need" : "abab"),
        })),
      ],
    ]);
  }

  function drive<Result>(task: QueryTask<Result>): {
    steps: number;
    completion: QueryCompletion<Result>;
  } {
    for (let steps = 1; ; steps++) {
      const completion = task.step(() => true);
      if (completion) return { steps, completion };
    }
  }

  test.each([
    ["by blocks", true],
    ["by rows", false],
  ])(
    "a filter over 64 KiB values yields between a few of them, %s",
    async (_name, blockFilter) => {
      const overlay = await overlayOf(SCHEMA, bodies());
      const specification: QuerySpecification = {
        version: 1,
        from: { collection: "events", as: "event" },
        where: {
          kind: "not",
          predicate: leaf("contains", "body", "need", true),
        },
        select: eventFields("id"),
      };
      const whole = new ColumnarQueryEngine(overlay, {
        capacityBytes: 1 << 30,
      }).query(specification, OPTIONS);
      const engine = engineOver(overlay, { blockFilter });
      const { steps, completion } = drive(engine.start(specification, OPTIONS));
      expect(completion.result).toEqual(whole);
      expect(completion.result).toEqual(
        referenceQuery(
          overlay,
          [{ name: "events", columns: ["id", "body"] }],
          specification,
        ),
      );
      // 128 KiB a slice: two values of 64 KiB, then the yield.
      expect(steps).toBeGreaterThanOrEqual(28);
    },
  );
});
