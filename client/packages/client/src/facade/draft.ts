import type {
  GeneratedClientCollectionDescriptor,
  GeneratedClientCrudOperation,
} from "../generated-schema.js";
import { captureRecord, requireEvery } from "./capture.js";

/** One row a command's `optimistic` writes, as plain captured data. */
export interface DraftOperation {
  readonly collection: string;
  readonly operation: GeneratedClientCrudOperation;
  /** The key columns, exactly. */
  readonly key: Readonly<Record<string, unknown>>;
  /** The patch for `update`, the whole row for `insert`, absent for `delete`. */
  readonly values: Readonly<Record<string, unknown>> | undefined;
}

/**
 * What `optimistic` writes to the drafts it is given. A draft takes any row of
 * any collection, because the backend may write what the page may not, and
 * stops taking writes once `optimistic` returns.
 */
export function recordDraft(
  descriptors: readonly GeneratedClientCollectionDescriptor[],
  optimistic: (db: Readonly<Record<string, object>>) => unknown,
): readonly DraftOperation[] {
  const recorded: DraftOperation[] = [];
  let recording = true;
  const record = (operation: DraftOperation): void => {
    if (!recording)
      throw new TypeError("optimistic has returned; write its rows in it");
    recorded.push(Object.freeze(operation));
  };
  const drafts = Object.create(null) as Record<string, object>;
  for (const { id, columns, primaryKey } of descriptors) {
    const keyColumns = new Set(primaryKey);
    const names = columns.map(({ name }) => name);
    const every = new Set(names);
    const others = new Set(names.filter((name) => !keyColumns.has(name)));
    const captureKey = (value: unknown, label: string) => {
      const key = captureRecord(value, keyColumns, label);
      requireEvery(key, primaryKey, label);
      return key;
    };
    drafts[id] = Object.freeze({
      insert: (row: unknown): void => {
        const values = captureRecord(row, every, "insert row");
        requireEvery(values, names, "insert row");
        const key = Object.freeze(
          Object.fromEntries(primaryKey.map((name) => [name, values[name]])),
        );
        record({ collection: id, operation: "insert", key, values });
      },
      update: (key: unknown, patch: unknown): void => {
        const captured = captureKey(key, "update key");
        const values = captureRecord(patch, others, "update patch");
        if (Object.keys(values).length === 0)
          throw new TypeError("update patch must change at least one column");
        record({
          collection: id,
          operation: "update",
          key: captured,
          values,
        });
      },
      delete: (key: unknown): void => {
        record({
          collection: id,
          operation: "delete",
          key: captureKey(key, "delete key"),
          values: undefined,
        });
      },
    });
  }
  try {
    optimistic(Object.freeze(drafts));
  } finally {
    recording = false;
  }
  return recorded;
}
