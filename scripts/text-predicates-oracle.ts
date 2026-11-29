#!/usr/bin/env node
/**
 * The text predicates against PostgreSQL. The same values sit in a temporary
 * PostgreSQL table and in an artifact, once as a `utf8` column and once as a
 * `dict` column, and one canonical transaction then updates, deletes and
 * inserts rows on both sides, so overlay rows are decided too. Each
 * predicate's ids, from the engine's block filter and from its row path, must
 * be the ids PostgreSQL's own expression selects, plain, negated and among
 * other predicates, under the database's default collation and under
 * `pg_c_utf8`.
 *
 * Under ICU's root collation, `pg_unicode_fast` and `C`, the script counts
 * the predicates that select other rows and fails unless every value or text
 * behind a difference holds a character `docs/postgresql.md` names for that
 * collation.
 *
 * The values are the incident example's prose and messages, with their case
 * changed, and values built to break a matcher: escapes, wildcards, 4-byte
 * characters, combining marks, and letters whose lower case is not ASCII or
 * is longer than they are.
 *
 * Usage: `DATABASE_URL=postgresql://... pnpm text-predicates:oracle`. The
 * table is temporary, so the script leaves nothing behind.
 */
import assert from "node:assert/strict";
import process from "node:process";

import pg from "pg";

import { encodeArtifact } from "../client/packages/core/src/artifact.fixture.ts";
import {
  openDirectColumnarArtifact,
  type DirectColumnarSchema,
} from "../client/packages/core/src/artifact.ts";
import {
  OverlayEngine,
  artifactBase,
  type CanonicalOperation,
  type SqlValue,
} from "../client/packages/core/src/overlay.ts";
import {
  ColumnarQueryEngine,
  configureQueryMeasurement,
  type QueryPredicate,
  type QuerySpecification,
} from "../client/packages/core/src/query.ts";
import type { TextOperator } from "../client/packages/core/src/text-match.ts";
import {
  CONTENT_COLUMNS,
  createContentGenerator,
} from "./bench-content-fixture.ts";

const DATABASE_ENV = "DATABASE_URL";

/** Values no prose holds. PostgreSQL text holds no NUL. */
const ADVERSARIAL = [
  "",
  " ",
  "a",
  "A",
  "abc",
  "ABC",
  "%",
  "_",
  "\\",
  "a%b",
  "a_b",
  "a\\b",
  "100%",
  "50\\",
  "\\%",
  "İstanbul",
  "istanbul",
  "ISTANBUL",
  "\u212A",
  "k",
  "K",
  "ß",
  "SS",
  "ẞ",
  "Σίσυφος",
  "ΣΊΣΥΦΟΣ",
  "σίσυφοσ",
  "ΌΣΟΣ ΚΑΙ",
  "é",
  "e\u0301",
  "É",
  "E\u0301",
  "🚀",
  "🚀🚀",
  "x🚀y",
  "\u{10FFFF}",
  "ǅ",
  "Ⅻ",
  "Ⓐ",
  "ﬀ",
  "ŉ",
  "Ⱥ",
  "ȿ",
  "Ꭰ",
  "a\tb",
  "  lead",
  "trail  ",
  "x\uFEFFy",
  "Ünïcödé",
  "ÜNÏCÖDÉ",
];

/** Texts and pattern parts that no prose word is. */
const NEEDLES = [
  "",
  " ",
  "a",
  "A",
  "%",
  "_",
  "\\",
  "a%",
  "\\%",
  "İ",
  "i",
  "I",
  "\u212A",
  "k",
  "ß",
  "ẞ",
  "SS",
  "σ",
  "Σ",
  "ς",
  "ΣΟΣ",
  "é",
  "É",
  "e\u0301",
  "\u0301",
  "🚀",
  "x🚀",
  "\u{10FFFF}",
  "ǆ",
  "ⅻ",
  "ⓐ",
  "ⱥ",
  "Ⱥ",
  "ꭰ",
  "\t",
  "lead",
  "  ",
  "\uFEFF",
  "ünï",
  "ÜNÏ",
  "=",
  ":",
  "/",
];

const ESCAPED = /[\\%_]/gu;
const literalPattern = (text: string) => text.replace(ESCAPED, "\\$&");

const SCHEMA: DirectColumnarSchema = {
  format: "calque-direct-columnar",
  version: 4,
  tables: [
    {
      name: "t",
      primaryKey: ["id"],
      columns: [
        { name: "id", type: "int64", nullable: false },
        { name: "u", type: "utf8", nullable: true },
        { name: "d", type: "dict", nullable: true },
      ],
    },
  ],
};

interface Leaf {
  readonly operator: TextOperator;
  readonly text: string;
  readonly ignoreCase: boolean;
}

function corpus(): (string | null)[] {
  const content = createContentGenerator();
  const titleSalt = CONTENT_COLUMNS.issues?.[0]?.salt ?? 5;
  const values: (string | null)[] = [];
  for (let index = 0; index < 8_000; index++) {
    let value =
      index % 2 === 0
        ? content.prose(titleSalt, index, 20 + (index % 100))
        : content.message(index, 40 + (index % 160));
    if (index % 5 === 1) value = value.toUpperCase();
    if (index % 5 === 2)
      value = value.replace(/\b\w/gu, (c) => c.toUpperCase());
    if (index % 13 === 0)
      value += ` ${ADVERSARIAL[index % ADVERSARIAL.length] ?? ""}`;
    values.push(index % 31 === 0 ? null : value);
  }
  // Blocks are 1,024 rows: the adversarial values straddle a boundary.
  values.splice(1_000, 0, ...ADVERSARIAL);
  return values;
}

function words(values: readonly (string | null)[]): string[] {
  const counts = new Map<string, number>();
  for (const value of values)
    for (const word of value?.split(/[^A-Za-z]+/u) ?? [])
      if (word.length > 2) counts.set(word, (counts.get(word) ?? 0) + 1);
  const ranked = [...counts].sort((left, right) => right[1] - left[1]);
  return [
    ...ranked.slice(0, 12),
    ...ranked.slice(-12),
    ...ranked.filter((_entry, index) => index % 97 === 0).slice(0, 12),
  ].map(([word]) => word);
}

/** The end of one value and the start of the next, which no row holds. */
function seams(values: readonly (string | null)[]): string[] {
  return [1_023, 2_047, 4_095, 6_000].flatMap((row) => {
    const left = values[row] ?? "";
    const right = values[row + 1] ?? "";
    return left.length > 2 && right.length > 2
      ? [`${left.slice(-3)}${right.slice(0, 3)}`]
      : [];
  });
}

function leaves(texts: readonly string[]): Leaf[] {
  const all: Leaf[] = [];
  for (const text of texts) {
    for (const operator of ["contains", "starts-with"] as const)
      for (const ignoreCase of [false, true])
        all.push({ operator, text, ignoreCase });
    const literal = literalPattern(text);
    const wild =
      literal.length > 2
        ? `${literal.slice(0, 1)}_${literal.slice(2)}`
        : literal;
    for (const pattern of [
      `%${literal}%`,
      `${literal}%`,
      `%${literal}`,
      literal,
      `%${wild}%`,
    ])
      all.push({ operator: "ilike", text: pattern, ignoreCase: true });
  }
  for (const pattern of [
    "%",
    "",
    "_",
    "__%__",
    "%\\%%",
    "%\\_%",
    "%\\\\%",
    "%=%/%",
    "%:%",
    "%a%e%i%",
    "%🚀_",
    "_🚀%",
    "%\\a%",
  ])
    all.push({ operator: "ilike", text: pattern, ignoreCase: true });
  return all;
}

type Shape = "plain" | "not" | "or-null" | "and-not";

function engineWhere(leaf: Leaf, column: string, shape: Shape): QueryPredicate {
  const field = { source: "t", column };
  const text: QueryPredicate = { kind: "text", field, ...leaf };
  if (shape === "plain") return text;
  if (shape === "not") return { kind: "not", predicate: text };
  if (shape === "or-null")
    return {
      kind: "or",
      predicates: [
        text,
        { kind: "is-null", expression: { kind: "field", field } },
      ],
    };
  return {
    kind: "and",
    predicates: [
      { kind: "not", predicate: text },
      {
        kind: "text",
        field,
        operator: "starts-with",
        text: "",
        ignoreCase: false,
      },
    ],
  };
}

function sqlWhere(
  leaf: Leaf,
  collation: string | undefined,
  shape: Shape,
): string {
  const value = collation ? `value COLLATE "${collation}"` : "value";
  const text = collation ? `$1::text COLLATE "${collation}"` : "$1::text";
  const [left, right] = leaf.ignoreCase
    ? [`lower(${value})`, `lower(${text})`]
    : [value, text];
  const expression =
    leaf.operator === "contains"
      ? `strpos(${left}, ${right}) > 0`
      : leaf.operator === "starts-with"
        ? `starts_with(${left}, ${right})`
        : `${value} ILIKE ${text}`;
  if (shape === "plain") return expression;
  if (shape === "not") return `NOT (${expression})`;
  if (shape === "or-null") return `(${expression}) OR value IS NULL`;
  return `NOT (${expression}) AND starts_with(value, '')`;
}

async function engineIds(
  engine: ColumnarQueryEngine,
  where: QueryPredicate,
): Promise<string[]> {
  const specification: QuerySpecification = {
    version: 1,
    from: { collection: "t", as: "t" },
    where,
    select: [{ kind: "field", field: { source: "t", column: "id" }, as: "id" }],
    orderBy: [{ by: "id", direction: "asc" }],
  };
  const ids: string[] = [];
  for (let offset = 0; ; offset += 10_000) {
    const window = engine.window(specification, { offset, count: 10_000 });
    for (const row of window.rows) ids.push(String(row[0]));
    if (offset + 10_000 >= window.total) return ids;
  }
}

async function main(): Promise<void> {
  const url = process.env[DATABASE_ENV];
  if (!url) throw new Error(`${DATABASE_ENV} must name a PostgreSQL database`);
  const values = corpus();
  const texts = [...NEEDLES, ...words(values), ...seams(values)];
  const allLeaves = leaves(texts);

  const encoder = new TextEncoder();
  const rows = values.map((value, index) => ({
    id: BigInt(index),
    u: value,
    d: value,
  }));
  const encoded = encodeArtifact(SCHEMA, new Map([["t", rows]]));
  const workspace = await openDirectColumnarArtifact(
    encoded.bytes.slice().buffer,
    {
      byteLength: encoded.byteLength,
      digest: encoded.digest,
      identity: encoded.identity,
      schema: SCHEMA,
    },
  );
  const overlay = new OverlayEngine([
    {
      name: "t",
      columns: ["id", "u", "d"],
      base: artifactBase(workspace.table("t"), ["id", "u", "d"]),
      primaryKey: ["id"],
    },
  ]);
  const key = (id: number) => ({
    collection: "t",
    primaryKey: encoder.encode(String(id)),
    key: [BigInt(id)],
  });
  const changes: { id: number; value: string | null | undefined }[] = [];
  const operations: CanonicalOperation[] = [];
  for (let id = 7; id < values.length; id += 101) {
    const value =
      id % 3 === 0 ? null : (ADVERSARIAL[id % ADVERSARIAL.length] ?? "");
    changes.push({ id, value });
    operations.push({
      kind: "update",
      ...key(id),
      changed: [1, 2].map((column) => ({ column, value })),
    });
  }
  for (let id = 11; id < values.length; id += 211) {
    changes.push({ id, value: undefined });
    operations.push({ kind: "delete", ...key(id) });
  }
  for (const [offset, value] of ADVERSARIAL.entries()) {
    const id = 100_000 + offset;
    const inserted: SqlValue[] = [BigInt(id), value, value];
    changes.push({ id, value });
    operations.push({ kind: "insert", ...key(id), values: inserted });
  }
  overlay.applyCanonical({ transactions: [{ mutationIds: [], operations }] });
  const engines = [true, false].map((blockFilter) => {
    const engine = new ColumnarQueryEngine(overlay, { capacityBytes: 1 << 30 });
    configureQueryMeasurement(engine, { blockFilter });
    return engine;
  });

  const client = new pg.Client({ connectionString: url });
  await client.connect();
  try {
    const { rows: about } = await client.query<{
      version: string;
      collation: string;
      provider: string;
    }>(
      "SELECT current_setting('server_version') AS version, datcollate AS collation, datlocprovider AS provider FROM pg_database WHERE datname = current_database()",
    );
    const server = about[0];
    assert.ok(server);
    const major = Number.parseInt(server.version, 10);
    await client.query(
      "CREATE TEMPORARY TABLE text_oracle (id bigint PRIMARY KEY, value text)",
    );
    await client.query(
      "INSERT INTO text_oracle SELECT * FROM unnest($1::bigint[], $2::text[])",
      [values.map((_value, index) => index), values],
    );
    for (const { id, value } of changes) {
      if (value === undefined)
        await client.query("DELETE FROM text_oracle WHERE id = $1", [id]);
      else
        await client.query(
          "INSERT INTO text_oracle VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET value = excluded.value",
          [id, value],
        );
    }
    const postgresIds = async (
      leaf: Leaf,
      collation: string | undefined,
      shape: Shape,
    ): Promise<string[]> => {
      const { rows: selected } = await client.query<{ id: string }>(
        `SELECT id FROM text_oracle WHERE ${sqlWhere(leaf, collation, shape)} ORDER BY id`,
        [leaf.text],
      );
      return selected.map(({ id }) => id);
    };

    let queries = 0;
    const failures: string[] = [];
    for (const leaf of allLeaves)
      for (const shape of ["plain", "not", "or-null", "and-not"] as const) {
        const expected = await postgresIds(leaf, undefined, shape);
        for (const column of ["u", "d"])
          for (const [path, engine] of engines.entries()) {
            queries++;
            const actual = await engineIds(
              engine,
              engineWhere(leaf, column, shape),
            );
            if (actual.join() !== expected.join())
              failures.push(
                `${shape} ${JSON.stringify(leaf)} over ${column} by ${path === 0 ? "blocks" : "rows"}: ${String(actual.length)} rows, PostgreSQL ${String(expected.length)}`,
              );
          }
      }

    // A difference under these collations must come from a character the
    // documentation names for it.
    const documented: Record<string, RegExp | undefined> = {
      pg_c_utf8: undefined,
      "und-x-icu": /[İΣ]/u,
      ...(major >= 18 ? { pg_unicode_fast: /[İΣ]/u } : {}),
      C: /[^\0-\x7f]/u,
    };
    const byValue = new Map(
      [
        ...values.entries(),
        ...changes.map(({ id, value }) => [id, value] as const),
      ].map(([id, value]) => [String(id), value ?? null]),
    );
    const collations: Record<string, number> = {};
    for (const [collation, allowed] of Object.entries(documented)) {
      let differing = 0;
      for (const leaf of allLeaves) {
        const actual = await postgresIds(leaf, collation, "plain");
        const expected = await engineIds(
          engines[0] as ColumnarQueryEngine,
          engineWhere(leaf, "u", "plain"),
        );
        queries++;
        if (actual.join() === expected.join()) continue;
        differing++;
        const left = new Set(actual);
        const right = new Set(expected);
        const rows = [
          ...actual.filter((id) => !right.has(id)),
          ...expected.filter((id) => !left.has(id)),
        ];
        for (const id of rows) {
          const value = byValue.get(id) ?? "";
          if (!allowed || !(allowed.test(value) || allowed.test(leaf.text)))
            failures.push(
              `${collation} ${JSON.stringify(leaf)} differs on ${JSON.stringify(value)}, which holds no character the documentation names`,
            );
        }
      }
      collations[collation] = differing;
    }

    const summary = {
      result: failures.length === 0 ? "PASS" : "FAIL",
      postgres: server.version,
      defaultCollation: `${server.collation} (${server.provider === "c" ? "libc" : server.provider === "i" ? "icu" : "builtin"})`,
      rows: values.length + changes.filter(({ id }) => id >= 100_000).length,
      overlayChanges: changes.length,
      predicates: allLeaves.length,
      queries,
      predicatesThatDifferByCollation: collations,
      failures: failures.slice(0, 40),
    };
    console.log(JSON.stringify(summary, null, 2));
    if (failures.length > 0) process.exitCode = 1;
  } finally {
    await client.end();
  }
}

await main();
