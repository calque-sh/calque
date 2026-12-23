import { describe, expect, it } from "vitest";
import {
  compileTextTest,
  isIlikePattern,
  type TextOperator,
} from "./text-match.js";
import { referenceTextMatch as reference } from "./text-match.fixture.js";

const encoder = new TextEncoder();

/** Tests `value` as a column holds it, between two others' bytes. */
function matches(
  operator: TextOperator,
  value: string,
  text: string,
  ignoreCase = false,
): boolean {
  const before = encoder.encode("xé%");
  const bytes = encoder.encode(value);
  const after = encoder.encode("ßx_");
  const column = new Uint8Array(before.length + bytes.length + after.length);
  column.set(before);
  column.set(bytes, before.length);
  column.set(after, before.length + bytes.length);
  return compileTextTest(operator, text, ignoreCase)(
    column,
    before.length,
    before.length + bytes.length,
  );
}

describe("text predicates", () => {
  it.each<[TextOperator, string, string, boolean, boolean]>([
    ["contains", "timeout in worker", "out", false, true],
    ["contains", "timeout in worker", "Out", false, false],
    ["contains", "timeout in worker", "Out", true, true],
    ["contains", "", "", false, true],
    ["contains", "", "a", false, false],
    ["contains", "ab", "abc", false, false],
    // The bytes on either side belong to other values.
    ["contains", "v", "xé%v", false, false],
    ["contains", "v", "vß", false, false],
    ["starts-with", "v", "vß", false, false],
    ["starts-with", "Straße", "stra", true, true],
    ["starts-with", "Straße", "tra", true, false],
    // One byte of a character is none.
    ["contains", "é", "Ã", false, false],
    ["contains", "Kelvin K", "k", true, true],
    ["contains", "K", "K", true, true],
    ["contains", "İstanbul", "istanbul", true, true],
    ["contains", "STRASSE", "ß", true, false],
    ["contains", "ẞ", "ß", true, true],
    ["contains", "ΟΔΟΣ", "οδοσ", true, true],
    ["contains", "ΟΔΟΣ", "οδος", true, false],
    ["contains", "ȺB", "ⱥb", true, true],
    ["contains", "🚀 Launch", "🚀 l", true, true],
    ["contains", "100%", "%", false, true],
    ["contains", "100", "%", false, false],
    ["ilike", "Timeout", "timeout", true, true],
    ["ilike", "Timeout", "TIME", true, false],
    ["ilike", "Timeout", "%OUT", true, true],
    ["ilike", "Timeout", "%OU", true, false],
    ["ilike", "Timeout", "t%t", true, true],
    ["ilike", "t", "t%t", true, false],
    ["ilike", "", "", true, true],
    ["ilike", "", "%", true, true],
    ["ilike", "", "_", true, false],
    ["ilike", "é", "_", true, true],
    ["ilike", "é", "__", true, false],
    ["ilike", "é", "%_%_", true, false],
    ["ilike", "🚀", "_", true, true],
    ["ilike", "é", "_", true, false],
    ["ilike", "é", "__", true, true],
    ["ilike", "a🚀b🚀c", "a_b%_c", true, true],
    ["ilike", "100%", "100\\%", true, true],
    ["ilike", "100x", "100\\%", true, false],
    ["ilike", "a_b", "a\\_b", true, true],
    ["ilike", "axb", "a\\_b", true, false],
    ["ilike", "a\\b", "a\\\\b", true, true],
    ["ilike", "axb", "a\\xB", true, true],
    ["ilike", "line\nbreak", "line_BREAK", true, true],
    ["ilike", "abcabd", "%ab_%d", true, true],
    ["ilike", "aXbXc", "%x%x%x%", true, false],
  ])(
    "%s of %j and %j, ignoreCase %s: %s",
    (operator, value, text, ignore, is) => {
      expect(matches(operator, value, text, ignore)).toBe(is);
      expect(reference(operator, value, text, ignore)).toBe(is);
    },
  );

  it("matches as the reference does on generated values", () => {
    let seed = 1;
    const random = (below: number) => {
      seed = (Math.imul(seed, 1_103_515_245) + 12_345) >>> 0;
      return Math.floor((seed / 2 ** 32) * below);
    };
    const letters = ["a", "A", "b", "é", "É", "K", "k", "İ", "i", "🚀", "Σ"];
    const text = (alphabet: readonly string[], length: number) =>
      Array.from(
        { length },
        () => alphabet[random(alphabet.length)] ?? "",
      ).join("");
    const outcomes = { true: 0, false: 0 };
    for (let round = 0; round < 40_000; round++) {
      const alphabet = letters.slice(0, 2 + random(letters.length - 1));
      const value = text(alphabet, random(round % 10 === 0 ? 80 : 12));
      const needle = text(alphabet, random(round % 10 === 0 ? 40 : 4));
      const pattern = text(
        [...alphabet, "%", "_", "\\%", "\\_", "\\\\", "\\a"],
        random(round % 10 === 0 ? 48 : 7),
      );
      for (const [operator, argument, ignoreCase] of [
        ["contains", needle, false],
        ["contains", needle, true],
        ["starts-with", needle, false],
        ["starts-with", needle, true],
        ["ilike", pattern, true],
      ] as const) {
        const expected = reference(operator, value, argument, ignoreCase);
        outcomes[`${expected}`]++;
        if (matches(operator, value, argument, ignoreCase) !== expected)
          expect.fail(
            `${operator} of ${JSON.stringify(value)} and ${JSON.stringify(argument)}, ignoreCase ${String(ignoreCase)}, is ${String(expected)}`,
          );
      }
    }
    expect(Math.min(outcomes.true, outcomes.false)).toBeGreaterThan(20_000);
  }, 60_000);

  it("takes time in proportion to the value whatever it is matched with", () => {
    const value = "a".repeat(1 << 20);
    const bytes = encoder.encode(value);
    for (const [operator, text] of [
      ["contains", `b${"a".repeat(1_000)}`],
      ["contains", `${"a".repeat(1_000)}b`],
      ["ilike", `%${"a".repeat(500)}_${"a".repeat(500)}b%`],
      ["ilike", `%${"a%".repeat(64)}b`],
    ] as const) {
      const test = compileTextTest(operator, text, true);
      // Processor time, so a loaded host does not count against the matcher.
      const started = process.cpuUsage();
      expect(test(bytes, 0, bytes.length)).toBe(false);
      const { user, system } = process.cpuUsage(started);
      expect((user + system) / 1_000).toBeLessThan(500);
    }
  }, 60_000);

  it("matches nothing with a text PostgreSQL cannot hold", () => {
    expect(matches("contains", "a�", "\ud800")).toBe(false);
    expect(matches("ilike", "a�", "%\ud800%")).toBe(false);
  });

  it("refuses a pattern that ends in its escape", () => {
    for (const pattern of ["\\", "a\\", "%\\\\\\"])
      expect(isIlikePattern(pattern), pattern).toBe(false);
    for (const pattern of ["", "\\\\", "a\\%", "\\a"])
      expect(isIlikePattern(pattern), pattern).toBe(true);
    expect(() => compileTextTest("ilike", "\\", true)).toThrow(TypeError);
    // Validation's check agrees with the matcher's own reading of the escapes.
    let patterns = [""];
    for (let length = 0; length < 6; length++)
      patterns = patterns.flatMap((pattern) =>
        ["", ..."\\a%_"].map((unit) => pattern + unit),
      );
    for (const pattern of new Set(patterns)) {
      let compiles = true;
      try {
        compileTextTest("ilike", pattern, true);
      } catch {
        compiles = false;
      }
      expect(isIlikePattern(pattern), pattern).toBe(compiles);
    }
  });
});
