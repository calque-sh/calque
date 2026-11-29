declare const databaseDefaultCapability: unique symbol;

/**
 * A column an insert leaves to PostgreSQL, and the value the page shows for it
 * until the stored row arrives. `databaseDefault` makes one.
 */
export interface DatabaseDefault<Value = unknown> {
  readonly [databaseDefaultCapability]: Value;
}

/** `Row` as an insert takes it when `Columns` may be left to PostgreSQL. */
export type WithDatabaseDefaults<
  Row extends object,
  Columns extends keyof Row,
> = Omit<Row, Columns> & {
  readonly [Column in Columns]: Row[Column] | DatabaseDefault<Row[Column]>;
};

const placeholders = new WeakMap<object, { readonly value: unknown }>();

/**
 * Leaves a column of an insert to its PostgreSQL default. The row shows
 * `placeholder` until the server's change to it carries the stored value.
 * Only a column its collection's command lists under `databaseDefaults` takes
 * one.
 */
export function databaseDefault<Value>(
  placeholder: Value,
): DatabaseDefault<Value> {
  const capability = Object.freeze(
    Object.create(null),
  ) as DatabaseDefault<Value>;
  placeholders.set(capability, { value: placeholder });
  return capability;
}

/** The placeholder `databaseDefault` was given, for a value it made. */
export function placeholderOf(
  value: unknown,
): { readonly value: unknown } | undefined {
  return typeof value === "object" && value !== null
    ? placeholders.get(value)
    : undefined;
}
