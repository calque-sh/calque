import { describe, expect, it } from "vitest";

import type { GeneratedClientCollectionDescriptor } from "../generated-schema.js";
import { recordDraft } from "./draft.js";

interface Draft {
  insert(row: object): void;
  update(key: object, patch: object): void;
  delete(key: object): void;
}

const descriptors: readonly GeneratedClientCollectionDescriptor[] = [
  {
    id: "tasks",
    tableId: "public.tasks",
    columns: [
      { name: "tenant", kind: "int64" },
      { name: "id", kind: "int64" },
      { name: "title", kind: "text" },
      { name: "done", kind: "bool" },
    ],
    primaryKey: ["tenant", "id"],
  },
];

const draft = (write: (tasks: Draft) => void) =>
  recordDraft(descriptors, (db) => {
    write(db.tasks as Draft);
  });

const key = { tenant: 1n, id: 2n };
const row = { ...key, title: "write it", done: false };

describe("recordDraft", () => {
  it("records each write in order, of a collection the page may not write", () => {
    expect(
      draft((tasks) => {
        tasks.insert(row);
        tasks.update(key, { done: true });
        tasks.delete(key);
      }),
    ).toEqual([
      { collection: "tasks", operation: "insert", key, values: row },
      {
        collection: "tasks",
        operation: "update",
        key,
        values: { done: true },
      },
      {
        collection: "tasks",
        operation: "delete",
        key,
        values: undefined,
      },
    ]);
  });

  it("records what a row held when it was written", () => {
    const written = { ...row };
    const [operation] = draft((tasks) => {
      tasks.insert(written);
      written.title = "another";
    });
    expect(operation?.values).toEqual(row);
  });

  it.each<[string, (tasks: Draft) => void, RegExp]>([
    [
      "an insert without a column",
      (tasks) => {
        tasks.insert({ ...key, title: "write it" });
      },
      /insert row must carry done/u,
    ],
    [
      "an insert of a column the collection has not",
      (tasks) => {
        tasks.insert({ ...row, owner: "me" });
      },
      /insert row/u,
    ],
    [
      "an update under part of a key",
      (tasks) => {
        tasks.update({ id: 2n }, { done: true });
      },
      /update key must carry tenant/u,
    ],
    [
      "an update of a key column",
      (tasks) => {
        tasks.update(key, { id: 3n });
      },
      /update patch/u,
    ],
    [
      "an update of nothing",
      (tasks) => {
        tasks.update(key, {});
      },
      /at least one column/u,
    ],
    [
      "a delete under part of a key",
      (tasks) => {
        tasks.delete({ tenant: 1n });
      },
      /delete key must carry id/u,
    ],
  ])("refuses %s", (_name, write, message) => {
    expect(() => draft(write)).toThrow(message);
  });

  it("takes no write once optimistic has returned", () => {
    let kept: Draft | undefined;
    draft((tasks) => {
      kept = tasks;
    });
    expect(() => kept?.delete(key)).toThrow(/has returned/u);
  });
});
