import type { TextOperator } from "./text-match.js";

/**
 * The text predicates over JavaScript strings, as PostgreSQL decides them
 * under a collation that folds case as Unicode's simple lower case does.
 */
export function referenceTextMatch(
  operator: TextOperator,
  value: string,
  text: string,
  ignoreCase: boolean,
): boolean {
  if (!value.isWellFormed() || !text.isWellFormed()) return false;
  const fold = (input: string) =>
    ignoreCase || operator === "ilike"
      ? Array.from(input, (point) =>
          point === "İ" ? "i" : point.toLowerCase(),
        ).join("")
      : input;
  if (operator === "contains") return fold(value).includes(fold(text));
  if (operator === "starts-with") return fold(value).startsWith(fold(text));
  const points = Array.from(fold(text));
  let source = "";
  for (let index = 0; index < points.length; index++) {
    const point = points[index] ?? "";
    if (point === "%") source += "[^]*";
    else if (point === "_") source += "[^]";
    else {
      const literal = point === "\\" ? (points[++index] ?? "") : point;
      source += literal.replace(/[\\^$.*+?()[\]{}|/]/u, "\\$&");
    }
  }
  return new RegExp(`^${source}$`, "u").test(fold(value));
}
