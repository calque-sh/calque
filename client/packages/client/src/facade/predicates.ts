import { CONTROL_CHARACTER, utf8ByteLengthAtMost } from "../limits.js";
import type { QueryPredicate } from "./types.js";

type PredicateLiteral = boolean | number | bigint | string | Uint8Array;

type PredicateOperator = "eq" | "neq" | "lt" | "lte" | "gt" | "gte";

type TextOperator = "contains" | "starts-with" | "ilike";

/** The columns of `Row` that hold text. */
export type TextColumn<Row extends object> = {
  [Column in keyof Row & string]: NonNullable<Row[Column]> extends string
    ? Column
    : never;
}[keyof Row & string];

/** How `contains` and `startsWith` compare. */
export interface TextMatchOptions {
  /**
   * Compare each character's Unicode simple lower case, as `lower()` does
   * under a libc UTF-8 collation or `pg_c_utf8`. The default is `false`.
   */
  readonly ignoreCase?: boolean;
}

/**
 * The inert description behind a sealed predicate. Column references are
 * unresolved names (`level` or `project.slug`); the builder resolves them
 * against its own source aliases when it compiles the query.
 */
export type PredicateNode =
  | {
      readonly kind: "compare";
      readonly operator: PredicateOperator;
      readonly column: string;
      readonly value: PredicateLiteral;
    }
  | {
      readonly kind: "is-null";
      readonly column: string;
      readonly negated: boolean;
    }
  | {
      readonly kind: "in-list";
      readonly column: string;
      readonly values: readonly PredicateLiteral[];
    }
  | {
      readonly kind: "text";
      readonly operator: TextOperator;
      readonly column: string;
      readonly text: string;
      readonly ignoreCase: boolean;
    }
  | { readonly kind: "and"; readonly predicates: readonly PredicateNode[] }
  | { readonly kind: "or"; readonly predicates: readonly PredicateNode[] }
  | { readonly kind: "not"; readonly predicate: PredicateNode };

const MAX_COLUMN_CODE_UNITS = 256;
const MAX_TEXT_BYTES = 1_024;
const nodes = new WeakMap<object, PredicateNode>();

function seal<Row extends object>(node: PredicateNode): QueryPredicate<Row> {
  const capability = Object.freeze(Object.create(null)) as QueryPredicate<Row>;
  nodes.set(capability, node);
  return capability;
}

/** Recovers the node behind a predicate the helpers produced, or throws. */
export function resolvePredicate(value: unknown): PredicateNode {
  const node =
    typeof value === "object" && value !== null ? nodes.get(value) : undefined;
  if (!node)
    throw new TypeError(
      "predicate must be built by the Calque predicate helpers",
    );
  return node;
}

export function sealColumnName(value: unknown): string {
  if (
    typeof value !== "string" ||
    value.length === 0 ||
    value.length > MAX_COLUMN_CODE_UNITS ||
    CONTROL_CHARACTER.test(value)
  )
    throw new TypeError("column must be a non-empty column name");
  return value;
}

function sealLiteral(
  operator: PredicateOperator | "inList",
  value: unknown,
): PredicateLiteral {
  // A comparison with NULL is never true, as in SQL, so a null literal could
  // only be a mistake for a NULL test.
  if (value === null)
    throw new TypeError(
      `${operator}() cannot compare with null; use isNull() or isNotNull()`,
    );
  if (
    typeof value === "boolean" ||
    typeof value === "bigint" ||
    typeof value === "string"
  )
    return value;
  if (typeof value === "number") {
    if (!Number.isFinite(value))
      throw new TypeError("predicate value must be a finite number");
    return value;
  }
  if (value instanceof Uint8Array) return Uint8Array.from(value);
  throw new TypeError(
    "predicate value must be a boolean, number, bigint, string, or bytes",
  );
}

function compare<Row extends object, Column extends keyof Row & string>(
  operator: PredicateOperator,
  column: Column,
  value: NonNullable<Row[Column]>,
): QueryPredicate<Row> {
  return seal({
    kind: "compare",
    operator,
    column: sealColumnName(column),
    value: sealLiteral(operator, value),
  });
}

/**
 * Matches rows whose `column` equals `value`. As in SQL, a row whose
 * `column` is NULL matches no comparison.
 */
export function eq<Row extends object, Column extends keyof Row & string>(
  column: Column,
  value: NonNullable<Row[Column]>,
): QueryPredicate<Row> {
  return compare("eq", column, value);
}

/**
 * Matches rows whose `column` differs from `value`. As in SQL, a row whose
 * `column` is NULL matches no comparison.
 */
export function neq<Row extends object, Column extends keyof Row & string>(
  column: Column,
  value: NonNullable<Row[Column]>,
): QueryPredicate<Row> {
  return compare("neq", column, value);
}

/**
 * Matches rows whose `column` is less than `value`. As in SQL, a row whose
 * `column` is NULL matches no comparison.
 */
export function lt<Row extends object, Column extends keyof Row & string>(
  column: Column,
  value: NonNullable<Row[Column]>,
): QueryPredicate<Row> {
  return compare("lt", column, value);
}

/**
 * Matches rows whose `column` is at most `value`. As in SQL, a row whose
 * `column` is NULL matches no comparison.
 */
export function lte<Row extends object, Column extends keyof Row & string>(
  column: Column,
  value: NonNullable<Row[Column]>,
): QueryPredicate<Row> {
  return compare("lte", column, value);
}

/**
 * Matches rows whose `column` is greater than `value`. As in SQL, a row whose
 * `column` is NULL matches no comparison.
 */
export function gt<Row extends object, Column extends keyof Row & string>(
  column: Column,
  value: NonNullable<Row[Column]>,
): QueryPredicate<Row> {
  return compare("gt", column, value);
}

/**
 * Matches rows whose `column` is at least `value`. As in SQL, a row whose
 * `column` is NULL matches no comparison.
 */
export function gte<Row extends object, Column extends keyof Row & string>(
  column: Column,
  value: NonNullable<Row[Column]>,
): QueryPredicate<Row> {
  return compare("gte", column, value);
}

/**
 * Matches rows whose `column` equals any of `values`, as PostgreSQL's
 * `column = ANY(values)` does, and as `or(...values.map((v) => eq(column, v)))`
 * does, but as one predicate whose size grows only with the values and which
 * the engine tests against a hash set. A row whose `column` is NULL matches
 * neither it nor its `not`. An empty list matches no row, so its `not`
 * matches every row, NULL included. A value is never null.
 */
export function inList<Row extends object, Column extends keyof Row & string>(
  column: Column,
  values: readonly NonNullable<Row[Column]>[],
): QueryPredicate<Row> {
  if (!Array.isArray(values))
    throw new TypeError("inList() needs an array of values");
  return seal({
    kind: "in-list",
    column: sealColumnName(column),
    values: Object.freeze(
      Array.from(values as readonly unknown[], (value) =>
        sealLiteral("inList", value),
      ),
    ),
  });
}

function textMatch<Row extends object>(
  operator: TextOperator,
  name: string,
  column: unknown,
  value: unknown,
  ignoreCase: unknown,
): QueryPredicate<Row> {
  if (typeof value !== "string")
    throw new TypeError(`${name}() needs a string to look for`);
  if (utf8ByteLengthAtMost(value, MAX_TEXT_BYTES) > MAX_TEXT_BYTES)
    throw new TypeError(
      `${name}() takes at most ${MAX_TEXT_BYTES} bytes of UTF-8`,
    );
  if (typeof ignoreCase !== "boolean")
    throw new TypeError(`${name}() ignoreCase must be a boolean`);
  return seal({
    kind: "text",
    operator,
    column: sealColumnName(column),
    text: value,
    ignoreCase,
  });
}

function ignoreCaseOf(options: TextMatchOptions | undefined): unknown {
  if (options === undefined) return false;
  if (typeof options !== "object" || options === null)
    throw new TypeError("text match options must be an object");
  return options.ignoreCase ?? false;
}

/**
 * Matches rows whose `column` holds `text` anywhere, as PostgreSQL's
 * `strpos(column, text) > 0` does, or `strpos(lower(column), lower(text)) > 0`
 * with `ignoreCase`. `text` is literal: `%` and `_` stand for themselves. An
 * empty `text` matches every row whose `column` is not NULL. A row whose
 * `column` is NULL matches neither it nor its `not`.
 */
export function contains<Row extends object>(
  column: TextColumn<Row>,
  text: string,
  options?: TextMatchOptions,
): QueryPredicate<Row> {
  return textMatch("contains", "contains", column, text, ignoreCaseOf(options));
}

/**
 * Matches rows whose `column` begins with `text`, as PostgreSQL's
 * `starts_with(column, text)` does, or `starts_with(lower(column),
 * lower(text))` with `ignoreCase`. NULL is treated as in `contains`.
 */
export function startsWith<Row extends object>(
  column: TextColumn<Row>,
  text: string,
  options?: TextMatchOptions,
): QueryPredicate<Row> {
  return textMatch(
    "starts-with",
    "startsWith",
    column,
    text,
    ignoreCaseOf(options),
  );
}

/**
 * Matches rows whose `column` matches `pattern` ignoring case, as
 * PostgreSQL's `column ILIKE pattern` does: `%` stands for any text, `_` for
 * one character, and `\` before a character for that character. A pattern
 * that ends in a lone `\` is refused, where PostgreSQL raises. NULL is
 * treated as in `contains`.
 */
export function ilike<Row extends object>(
  column: TextColumn<Row>,
  pattern: string,
): QueryPredicate<Row> {
  if (typeof pattern === "string" && endsInLoneBackslash(pattern))
    throw new TypeError("ilike() pattern ends in a lone backslash");
  return textMatch("ilike", "ilike", column, pattern, true);
}

function endsInLoneBackslash(pattern: string): boolean {
  let index = pattern.length;
  while (index > 0 && pattern[index - 1] === "\\") index--;
  return (pattern.length - index) % 2 === 1;
}

/** Matches rows whose `column` is NULL. */
export function isNull<Row extends object>(
  column: keyof Row & string,
): QueryPredicate<Row> {
  return seal({
    kind: "is-null",
    column: sealColumnName(column),
    negated: false,
  });
}

/** Matches rows whose `column` is not NULL. */
export function isNotNull<Row extends object>(
  column: keyof Row & string,
): QueryPredicate<Row> {
  return seal({
    kind: "is-null",
    column: sealColumnName(column),
    negated: true,
  });
}

function combine<Row extends object>(
  kind: "and" | "or",
  predicates: readonly QueryPredicate<Row>[],
): QueryPredicate<Row> {
  if (predicates.length === 0)
    throw new TypeError(`${kind}() needs at least one predicate`);
  return seal({
    kind,
    predicates: Object.freeze(predicates.map(resolvePredicate)),
  });
}

/** Matches rows that every predicate matches; needs at least one. */
export function and<Row extends object>(
  ...predicates: readonly QueryPredicate<Row>[]
): QueryPredicate<Row> {
  return combine("and", predicates);
}

/** Matches rows that any predicate matches; needs at least one. */
export function or<Row extends object>(
  ...predicates: readonly QueryPredicate<Row>[]
): QueryPredicate<Row> {
  return combine("or", predicates);
}

/**
 * Matches rows `predicate` rejects. As in SQL, a row it cannot decide, such
 * as one whose compared column is NULL, matches neither it nor its `not`.
 */
export function not<Row extends object>(
  predicate: QueryPredicate<Row>,
): QueryPredicate<Row> {
  return seal({ kind: "not", predicate: resolvePredicate(predicate) });
}
