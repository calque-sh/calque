import { describe, expect, it, vi } from "vitest";
import {
  ColumnarQueryEngine,
  OverlayEngine,
  validateQuerySpecification,
  type QuerySpecification,
  type SqlValue,
} from "@calque/core";

import type { GeneratedClientCollectionDescriptor } from "../generated-schema.js";
import { createCollectionFacade } from "./collection.js";
import {
  and,
  contains,
  eq,
  ilike,
  isNull,
  not,
  or,
  startsWith,
} from "./predicates.js";
import type { FacadePort } from "./port.js";
import type {
  CollectionFacade,
  CollectionShape,
  QueryPredicate,
} from "./types.js";

interface TaskRow {
  readonly id: bigint;
  readonly title: string | null;
  readonly status: "todo" | "done";
  readonly owner_id: bigint;
  readonly score: number | null;
}
interface OwnerRow {
  readonly id: bigint;
  readonly name: string;
}
type Tasks = CollectionShape<TaskRow, { readonly id: bigint }>;
type Owners = CollectionShape<OwnerRow, { readonly id: bigint }>;

const TASKS: GeneratedClientCollectionDescriptor = {
  id: "tasks",
  tableId: "public.tasks",
  columns: [
    { name: "id", kind: "int64" },
    { name: "title", kind: "text" },
    { name: "status", kind: "text" },
    { name: "owner_id", kind: "int64" },
    { name: "score", kind: "f64" },
  ],
  primaryKey: ["id"],
};
const OWNERS: GeneratedClientCollectionDescriptor = {
  id: "owners",
  tableId: "public.owners",
  columns: [
    { name: "id", kind: "int64" },
    { name: "name", kind: "text" },
  ],
  primaryKey: ["id"],
};

const TABLES: Readonly<Record<string, readonly (readonly SqlValue[])[]>> = {
  tasks: [
    [1n, "Fix the Login page", "todo", 10n, 0.5],
    [2n, "login: 100% broken", "done", 20n, null],
    [3n, null, "todo", 10n, 0.1],
    [4n, "Straße repair", "done", 20n, 0.9],
    [5n, "", "todo", 30n, 0.3],
    [6n, "ΣΊΣΥΦΟΣ log", "todo", 10n, 0.7],
  ],
  owners: [
    [10n, "Ada"],
    [20n, "Grace"],
    [30n, "İlkay"],
  ],
};

function facades() {
  const descriptors = [TASKS, OWNERS];
  const engine = new ColumnarQueryEngine(
    new OverlayEngine(
      descriptors.map(({ id, columns }) => {
        const values = TABLES[id] ?? [];
        return {
          name: id,
          columns: columns.map(({ name }) => name),
          base: {
            rows: values.length,
            lookupKey: () => -1,
            valueAt: (column: number, row: number) =>
              values[row]?.[column] ?? null,
          },
          primaryKey: ["id"],
        };
      }),
    ),
    { capacityBytes: 1 << 30 },
  );
  const runQuery = vi.fn<FacadePort["runQuery"]>(async (specification) =>
    engine.query(specification),
  );
  const kinds = new Map(
    descriptors.map(({ id, columns }) => [
      id,
      new Map(columns.map(({ name, kind }) => [name, kind])),
    ]),
  );
  const unused = () => {
    throw new Error("not used here");
  };
  const port: FacadePort = {
    columnsOf: (collection) => kinds.get(collection),
    runQuery,
    runWindow: unused,
    runTogether: vi.fn(),
    subscribeQuery: unused,
    subscribeWindow: unused,
    slice: vi.fn(async () => []),
    mutate: vi.fn(),
  };
  return {
    runQuery,
    tasks: createCollectionFacade(port, TASKS) as CollectionFacade<Tasks>,
    owners: createCollectionFacade(port, OWNERS) as CollectionFacade<Owners>,
  };
}

function lastSpecification(
  runQuery: ReturnType<typeof facades>["runQuery"],
): QuerySpecification {
  const call = runQuery.mock.calls.at(-1);
  if (!call) throw new Error("no query ran");
  return call[0];
}

describe("text predicates", () => {
  it.each<[string, QueryPredicate<TaskRow>, readonly bigint[]]>([
    ["contains", contains("title", "log"), [2n, 6n]],
    [
      "contains ignoring case",
      contains("title", "LOG", { ignoreCase: true }),
      [1n, 2n, 6n],
    ],
    ["contains takes % as itself", contains("title", "100%"), [2n]],
    [
      "an empty text matches every title but NULL",
      contains("title", ""),
      [1n, 2n, 4n, 5n, 6n],
    ],
    [
      "not contains leaves out the NULL title",
      not(contains("title", "log")),
      [1n, 4n, 5n],
    ],
    ["startsWith", startsWith("title", "Fix"), [1n]],
    [
      "startsWith ignoring case",
      startsWith("title", "LOGIN", { ignoreCase: true }),
      [2n],
    ],
    ["startsWith on an enum's label", startsWith("status", "do"), [2n, 4n]],
    ["ilike", ilike("title", "%login%"), [1n, 2n]],
    ["ilike's _ is one character", ilike("title", "stra_e%"), [4n]],
    ["ilike's escaped %", ilike("title", "%100\\%%"), [2n]],
    ["ilike folds each sigma alone", ilike("title", "σίσυφοσ%"), [6n]],
    ["ilike of %", ilike("title", "%"), [1n, 2n, 4n, 5n, 6n]],
    [
      "not ilike leaves out the NULL title",
      not(ilike("title", "%e%")),
      [5n, 6n],
    ],
    [
      "among other predicates",
      or(and(contains("title", "o"), eq("status", "todo")), isNull("title")),
      [1n, 3n, 6n],
    ],
  ])(
    "%s filters rows when the core engine runs it",
    async (_name, predicate, ids) => {
      const selected = await facades()
        .tasks.query()
        .where(predicate)
        .select("id")
        .orderBy("id")
        .run();
      expect(selected.map((row) => row.id)).toEqual(ids);
    },
  );

  it("matches a joined column", async () => {
    const { tasks, owners } = facades();
    const selected = await tasks
      .query()
      .join(owners, "owner", { left: "owner_id", right: "id" })
      .where(ilike("owner.name", "i%"))
      .select("id")
      .orderBy("id")
      .run();
    expect(selected.map((row) => row.id)).toEqual([5n]);
  });

  it("compiles to one text node the engine validates", async () => {
    const { runQuery, tasks } = facades();
    await tasks
      .query()
      .where(startsWith("title", "Fix", { ignoreCase: true }))
      .select("id")
      .run();
    const specification = lastSpecification(runQuery);
    expect(specification.where).toEqual({
      kind: "text",
      operator: "starts-with",
      field: { source: "tasks", column: "title" },
      text: "Fix",
      ignoreCase: true,
    });
    expect(() => validateQuerySpecification(specification)).not.toThrow();
  });

  it("refuses a column that does not hold text when the query is built", () => {
    const { tasks } = facades();
    expect(() =>
      tasks.query().where(contains<TaskRow>("score" as never, "1")),
    ).toThrow("tasks.score holds f64, not text");
    // @ts-expect-error `score` holds numbers.
    contains<TaskRow>("score", "1");
  });

  it("refuses what PostgreSQL would refuse, and what the engine would not take", () => {
    expect(() => ilike<TaskRow>("title", "50\\")).toThrow(
      "ilike() pattern ends in a lone backslash",
    );
    expect(() => ilike<TaskRow>("title", "50\\\\\\")).toThrow("lone backslash");
    expect(() => ilike<TaskRow>("title", "50\\\\")).not.toThrow();
    expect(() => contains<TaskRow>("title", null as never)).toThrow(
      "contains() needs a string to look for",
    );
    expect(() => startsWith<TaskRow>("title", "é".repeat(513))).toThrow(
      "startsWith() takes at most 1024 bytes of UTF-8",
    );
    expect(() => startsWith<TaskRow>("title", "é".repeat(512))).not.toThrow();
    expect(() =>
      contains<TaskRow>("title", "x", { ignoreCase: "yes" as never }),
    ).toThrow("contains() ignoreCase must be a boolean");
    expect(() => contains<TaskRow>("title", "x", null as never)).toThrow(
      "text match options must be an object",
    );
    expect(() => contains<TaskRow>("" as never, "x")).toThrow(
      "non-empty column name",
    );
  });
});
