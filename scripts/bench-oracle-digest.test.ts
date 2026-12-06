import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { runInNewContext } from "node:vm";
import test from "node:test";

import {
  canonicalPageCell,
  cellArray,
  type OraclePage,
  type OracleTable,
  pageDigest,
  pageOracle,
  type PageDigest,
  tableDigest,
} from "./bench-oracle.ts";

type Row = Record<string, unknown>;

/**
 * `pageDigest` as a page runs it: its source evaluated in a context of its
 * own, so a reference to anything outside the function fails here as it
 * would in Chrome.
 */
function inPage(db: Record<string, readonly Row[]>, failSlices = false) {
  const context = {
    crypto: globalThis.crypto,
    TextEncoder,
    __incidents: {
      db: Object.fromEntries(
        Object.entries(db).map(([name, rows]) => [
          name,
          {
            slice: (start: number, count: number) =>
              failSlices
                ? Promise.reject(new Error("the engine stopped"))
                : Promise.resolve(rows.slice(start, start + count)),
          },
        ]),
      ),
    },
  };
  const run = runInNewContext(`(${pageDigest.toString()})`, context) as (
    argument: Parameters<typeof pageDigest>[0],
  ) => ReturnType<typeof pageDigest>;
  // A round trip through JSON, as the result crosses from the page.
  return async (tables: readonly OracleTable[], window: number) =>
    JSON.parse(JSON.stringify(await run({ tables, window }))) as Awaited<
      ReturnType<typeof pageDigest>
    >;
}

/** PostgreSQL's reference for `rows`, built as `referenceSql` would print it. */
function reference(table: OracleTable, rows: readonly Row[]) {
  const map = new Map<string, string>();
  for (const row of rows) {
    const cells = table.columns.map((column) =>
      canonicalPageCell(
        column.kind,
        typeof row[column.name] === "bigint"
          ? String(row[column.name])
          : row[column.name],
      ),
    );
    map.set(
      cellArray(table.primaryKey.map((index) => cells[index] ?? null)),
      createHash("md5").update(cellArray(cells), "utf8").digest("hex"),
    );
  }
  return map;
}

const EVENTS: OracleTable = {
  collection: "events",
  schema: "incidents",
  table: "events",
  columns: [
    { name: "id", kind: "uuid" },
    { name: "seq", kind: "int64" },
    { name: "level", kind: "int32" },
    { name: "open", kind: "bool" },
    { name: "at", kind: "timestamp" },
    { name: "message", kind: "utf8" },
    { name: "detail", kind: "json" },
  ],
  primaryKey: [0],
};

const TEXTS = [
  "",
  "plain",
  'quote " backslash \\ tab \t newline \n',
  "é ü ß ç",
  "日本語のテキスト",
  "emoji 🚀🔥 and a family 👨‍👩‍👧",
  "control \u0001 \u001f \u007f",
  "x".repeat(55),
  "x".repeat(56),
  "x".repeat(63),
  "x".repeat(64),
  "y".repeat(119),
  "z".repeat(320),
  "ß".repeat(200),
];

function eventRows(count: number): Row[] {
  return Array.from({ length: count }, (_, n) => ({
    id: `00000000-0000-4000-8000-${n.toString(16).padStart(12, "0")}`,
    seq: n % 3 === 0 ? BigInt(-n) * 1_000_000_007n : String(n * 977),
    level: n % 5 === 0 ? null : (n % 7) - 3,
    open: n % 4 === 0 ? null : n % 2 === 0,
    at:
      n % 3 === 0
        ? `2026-12-0${String((n % 9) + 1)}T10:11:12Z`
        : n % 3 === 1
          ? `2026-01-02T03:04:05.${String(n % 1000).padStart(3, "0")}Z`
          : `1999-12-31T23:59:59.${String(n % 1_000_000).padStart(6, "0")}Z`,
    message: TEXTS[n % TEXTS.length],
    detail:
      n % 6 === 0
        ? null
        : {
            ß: n,
            a: [1, "two", null, { ü: true }],
            bb: { "🚀": "rocket", z: -n },
            [String(n % 4)]: "key",
          },
  }));
}

const KEYED: OracleTable = {
  collection: "tags",
  schema: "incidents",
  table: "tags",
  columns: [
    { name: "issue", kind: "int64" },
    { name: "tag", kind: "utf8" },
  ],
  primaryKey: [0, 1],
};

const TAGS: Row[] = [
  { issue: 2n, tag: "b" },
  { issue: 10n, tag: "a" },
  { issue: 1n, tag: "日本" },
  { issue: 1n, tag: "a" },
];

/** A page that reads its rows from `db` and takes its digest in a context of its own. */
function digestPage(
  db: Record<string, Row[]>,
  options: { readonly check?: boolean; readonly count?: () => number } = {},
): OraclePage & { slices: number } {
  const digest = inPage(db);
  const page = {
    slices: 0,
    check: options.check === true,
    publications: () => Promise.resolve(options.count?.() ?? 1),
    slice: (
      collection: string,
      columns: readonly string[],
      start: number,
      count: number,
    ) => {
      page.slices += 1;
      return Promise.resolve(
        (db[collection] ?? [])
          .slice(start, start + count)
          .map((row) =>
            columns.map((name) =>
              typeof row[name] === "bigint" ? String(row[name]) : row[name],
            ),
          ),
      );
    },
    digest,
  };
  return page;
}

test("the page's digest of each table is the oracle's tableDigest of PostgreSQL's rows", async () => {
  const rows = eventRows(3_001);
  const digest = (await inPage({ events: rows, tags: TAGS })(
    [EVENTS, KEYED],
    500,
  )) as PageDigest;
  assert.equal("failure" in digest, false);
  assert.deepEqual(
    digest.tables.map(({ collection, rows, unreadable }) => ({
      collection,
      rows,
      unreadable,
    })),
    [
      { collection: "events", rows: 3_001, unreadable: null },
      { collection: "tags", rows: 4, unreadable: null },
    ],
  );
  assert.equal(digest.tables[0]?.digest, tableDigest(reference(EVENTS, rows)));
  assert.equal(digest.tables[1]?.digest, tableDigest(reference(KEYED, TAGS)));
});

test("the page's MD5 is RFC 1321's at every padding boundary and in every script", async () => {
  const table: OracleTable = {
    collection: "texts",
    schema: "s",
    table: "texts",
    columns: [
      { name: "id", kind: "int32" },
      { name: "text", kind: "utf8" },
    ],
    primaryKey: [0],
  };
  const rows: Row[] = [];
  for (let length = 0; length < 300; length += 1)
    rows.push({ id: length, text: "q".repeat(length) });
  TEXTS.forEach((text, n) => rows.push({ id: 1_000 + n, text }));
  rows.push({ id: 2_000, text: "€".repeat(70_000) });
  const digest = (await inPage({ texts: rows })([table], 64)) as PageDigest;
  assert.equal(digest.tables[0]?.digest, tableDigest(reference(table, rows)));
});

test("a page that matches PostgreSQL passes on its digests alone, with no row read here", async () => {
  const rows = eventRows(400);
  const page = digestPage({ events: rows });
  const result = await pageOracle(
    page,
    [EVENTS],
    new Map([["events", reference(EVENTS, rows)]]),
    { window: 100 },
  );
  assert.equal(result.passed, true);
  assert.equal(result.unsettled, null);
  assert.equal(page.slices, 0);
  assert.equal(result.enumerations.length, 2);
  assert.equal(result.digest?.outcome, "matched");
  assert.equal(result.digest?.fullMs, null);
  assert.deepEqual(result.tables, [
    {
      collection: "events",
      pageRows: 400,
      referenceRows: 400,
      differenceCount: 0,
      differences: [],
    },
  ]);
});

test("a corrupted page fails its digest and is read row by row, so the failure names its rows", async () => {
  const rows = eventRows(400);
  const expected = new Map([["events", reference(EVENTS, rows)]]);
  const corrupt = (change: (rows: Row[]) => Row[]) =>
    pageOracle(
      digestPage({ events: change(rows.map((row) => ({ ...row }))) }),
      [EVENTS],
      expected,
      {
        window: 100,
      },
    );

  const changed = await corrupt((page) => {
    page[17] = { ...page[17], message: "tampered" };
    return page;
  });
  assert.equal(changed.passed, false);
  assert.equal(changed.digest?.outcome, "mismatched");
  assert.deepEqual(changed.problems, [
    "events: 1 rows differ (400 on the page, 400 in PostgreSQL)",
  ]);
  assert.equal(changed.tables[0]?.differences[0]?.kind, "different");
  assert.match(
    changed.tables[0]?.differences[0]?.key ?? "",
    /00000000-0000-4000-8000-000000000011/u,
  );

  const missing = await corrupt((page) => page.filter((_, n) => n !== 3));
  assert.equal(missing.digest?.outcome, "mismatched");
  assert.equal(missing.tables[0]?.differences[0]?.kind, "missing");

  const repeated = await corrupt((page) => [...page, page[0] ?? {}]);
  assert.equal(repeated.digest?.outcome, "mismatched");
  assert.equal(repeated.tables[0]?.differences[0]?.kind, "repeated");

  const unreadable = await corrupt((page) => {
    page[5] = { ...page[5], level: "3" };
    return page;
  });
  assert.equal(unreadable.digest?.outcome, "mismatched");
  assert.equal(unreadable.tables[0]?.differences[0]?.kind, "unreadable");

  // The order the page reads its rows in does not move a table's digest.
  const reordered = await corrupt((page) => [...page].reverse());
  assert.equal(reordered.passed, true);
  assert.equal(reordered.digest?.outcome, "matched");
});

test("check mode reads every page row by row as well and records that both agreed", async () => {
  const rows = eventRows(250);
  const page = digestPage({ events: rows }, { check: true });
  const result = await pageOracle(
    page,
    [EVENTS],
    new Map([["events", reference(EVENTS, rows)]]),
    { window: 100 },
  );
  assert.equal(result.passed, true);
  assert.equal(result.digest?.outcome, "matched");
  assert.equal(result.digest?.checked, true);
  assert.equal(typeof result.digest?.fullMs, "number");
  assert.equal(page.slices, 6);
});

test("a digest that disagrees with a row-by-row pass is recorded, and the row-by-row verdict stands", async () => {
  const rows = eventRows(50);
  const page = digestPage({ events: rows });
  const wrong: OraclePage = {
    ...page,
    digest: async (tables, window) => {
      const read = await page.digest?.(tables, window);
      if (read === undefined || "failure" in read) return { failure: "none" };
      return {
        ...read,
        tables: read.tables.map((table) => ({ ...table, digest: "0" })),
      };
    },
  };
  const result = await pageOracle(
    wrong,
    [EVENTS],
    new Map([["events", reference(EVENTS, rows)]]),
  );
  assert.equal(result.passed, true);
  assert.equal(result.digest?.outcome, "disagreed");
});

test("a page that cannot take a digest is read row by row, at the cost of the time only", async () => {
  const rows = eventRows(50);
  const failing = inPage({ events: rows }, true);
  const page: OraclePage = {
    ...digestPage({ events: rows }),
    digest: failing,
  };
  const result = await pageOracle(
    page,
    [EVENTS],
    new Map([["events", reference(EVENTS, rows)]]),
  );
  assert.equal(result.passed, true);
  assert.equal(result.digest?.outcome, "failed");
  assert.equal(result.digest?.failure, "the engine stopped");

  const noCrypto = runInNewContext(`(${pageDigest.toString()})`, {
    TextEncoder,
  }) as typeof pageDigest;
  assert.deepEqual(
    JSON.parse(
      JSON.stringify(await noCrypto({ tables: [EVENTS], window: 10 })),
    ),
    {
      failure: "the page has no crypto.subtle",
    },
  );
});

test("digests that move between enumerations settle as the row-by-row oracle does", async () => {
  // The engine applies a batch after the first digest and the page never
  // counts it: the first digest read a row the second did not.
  const rows = eventRows(30);
  const db = { events: rows.map((row) => ({ ...row })) };
  db.events[4] = { ...db.events[4], message: "stale" };
  let reads = 0;
  const page = digestPage(db, { count: () => 3 });
  const moving: OraclePage = {
    ...page,
    digest: async (tables, window) => {
      const read = await page.digest?.(tables, window);
      reads += 1;
      if (reads === 1) db.events[4] = { ...rows[4] };
      if (read === undefined) throw new Error("no digest");
      return read;
    },
  };
  const result = await pageOracle(
    moving,
    [EVENTS],
    new Map([["events", reference(EVENTS, rows)]]),
  );
  assert.deepEqual(
    result.enumerations.map(({ before, after }) => [before, after]),
    [
      [3, 3],
      [3, 3],
      [3, 3],
    ],
  );
  const digests = result.enumerations.map(({ digest }) => digest);
  assert.notEqual(digests[0], digests[1]);
  assert.equal(digests[1], digests[2]);
  assert.equal(result.unsettled, null);
  assert.equal(result.passed, true);
  assert.equal(result.digest?.outcome, "matched");

  let ticking = 0;
  const busy = digestPage({ events: rows }, { count: () => (ticking += 1) });
  const unsettled = await pageOracle(
    busy,
    [EVENTS],
    new Map([["events", reference(EVENTS, rows)]]),
    { attempts: 3 },
  );
  assert.equal(unsettled.passed, false);
  assert.equal(unsettled.digest?.outcome, "unsettled");
  assert.match(unsettled.unsettled ?? "", /^no two enumerations in a row/u);
  assert.equal(busy.slices, 0);
});
