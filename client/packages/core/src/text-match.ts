export type TextOperator = "contains" | "starts-with" | "ilike";

/** A value's UTF-8 bytes, `bytes[start]` up to `bytes[end]`. */
export type TextTest = (
  bytes: Uint8Array,
  start: number,
  end: number,
) => boolean;

const encoder = new TextEncoder();
const BACKSLASH = "\\";

/** What a byte folds to when case counts. */
const SAME = Uint8Array.from({ length: 256 }, (_unused, byte) => byte);
/** What an ASCII byte folds to when case is ignored; others stay. */
const LOWER = SAME.map((byte) =>
  byte >= 0x41 && byte <= 0x5a ? byte + 32 : byte,
);

const isContinuation = (byte: number | undefined): boolean =>
  byte !== undefined && (byte & 0xc0) === 0x80;

const folds = new Map<number, number>();

/**
 * A code point's Unicode simple lower case. `toLowerCase` maps a lone code
 * point to one code point, its simple lower case, except U+0130.
 */
function foldCodePoint(point: number): number {
  let fold = folds.get(point);
  if (fold === undefined) {
    fold =
      point === 0x130
        ? 0x69
        : (String.fromCodePoint(point).toLowerCase().codePointAt(0) ?? point);
    folds.set(point, fold);
  }
  return fold;
}

let scratch = new Uint8Array(1_024);

/** A value folded, in bytes the next call overwrites. */
function fold(bytes: Uint8Array, start: number, end: number): Uint8Array {
  // The longest fold is U+023A's, two bytes to three.
  const capacity = 2 * (end - start);
  if (scratch.length < capacity) scratch = new Uint8Array(capacity);
  const folded = scratch;
  let length = 0;
  for (let index = start; index < end;) {
    const lead = bytes[index++] ?? 0;
    if (lead < 0x80) {
      folded[length++] = LOWER[lead] ?? 0;
      continue;
    }
    const size = lead < 0xe0 ? 1 : lead < 0xf0 ? 2 : 3;
    let point = lead & (0x3f >> size);
    const next = Math.min(end, index + size);
    while (index < next) point = (point << 6) | ((bytes[index++] ?? 0) & 0x3f);
    point = point > 0x10ffff ? 0xfffd : foldCodePoint(point);
    if (point < 0x80) folded[length++] = point;
    else if (point < 0x800) {
      folded[length++] = 0xc0 | (point >> 6);
      folded[length++] = 0x80 | (point & 0x3f);
    } else if (point < 0x10000) {
      folded[length++] = 0xe0 | (point >> 12);
      folded[length++] = 0x80 | ((point >> 6) & 0x3f);
      folded[length++] = 0x80 | (point & 0x3f);
    } else {
      folded[length++] = 0xf0 | (point >> 18);
      folded[length++] = 0x80 | ((point >> 12) & 0x3f);
      folded[length++] = 0x80 | ((point >> 6) & 0x3f);
      folded[length++] = 0x80 | (point & 0x3f);
    }
  }
  return folded.subarray(0, length);
}

/** The text as the matcher compares it. */
function needleOf(text: string, ignoreCase: boolean): Uint8Array {
  const bytes = encoder.encode(text);
  return ignoreCase ? fold(bytes, 0, bytes.length).slice() : bytes;
}

/** Any one character, among a pattern's bytes. */
const ANY = -1;

/** What stands between two `%`: bytes, and `ANY` where `_` stood. */
type Segment = readonly number[];

/** A search of one segment: where its first match in a value ends, or -1. */
type Search = (
  bytes: Uint8Array,
  start: number,
  end: number,
  foldOf: Uint8Array,
) => number;

/**
 * Horspool's search, which steps over most of a value, and which hands what is
 * left of one that makes it compare too much to the linear one.
 */
function literalSearch(needle: Uint8Array): Search {
  const size = needle.length;
  const last = size - 1;
  const skips = new Uint16Array(256).fill(size);
  for (let index = 0; index < last; index++)
    skips[needle[index] ?? 0] = last - index;
  const linear = bitParallelSearch(Array.from(needle));
  return (bytes, start, end, foldOf) => {
    let budget = 4 * (end - start);
    for (let from = start; from + size <= end;) {
      const tail = foldOf[bytes[from + last] ?? 0] ?? 0;
      let index = last;
      while (index >= 0 && foldOf[bytes[from + index] ?? 0] === needle[index])
        index--;
      if (index < 0) return from + size;
      budget -= size - index;
      if (budget < 0) return linear(bytes, from, end, foldOf);
      from += skips[tail] ?? 1;
    }
    return -1;
  };
}

/**
 * Shift-And: bit `n` of the state says the value's bytes up to here end with
 * the segment's first `n + 1` items. Each byte costs one step a word, whatever
 * the value and the segment.
 */
function bitParallelSearch(segment: Segment): Search {
  const words = Math.ceil(segment.length / 32);
  const accepts = new Uint32Array(256 * words);
  // An `ANY` that took a character's first byte also takes the rest of it.
  const stays = new Uint32Array(words);
  segment.forEach((item, index) => {
    const word = index >> 5;
    const bit = 1 << (index & 31);
    const set = (array: Uint32Array, at: number) => {
      array[at] = (array[at] ?? 0) | bit;
    };
    if (item !== ANY) set(accepts, item * words + word);
    else {
      set(stays, word);
      for (let byte = 0; byte < 256; byte++)
        if (!isContinuation(byte)) set(accepts, byte * words + word);
    }
  });
  const final = 1 << ((segment.length - 1) & 31);
  const state = new Uint32Array(words);
  return (bytes, start, end, foldOf) => {
    state.fill(0);
    for (let index = start; index < end; index++) {
      const byte = foldOf[bytes[index] ?? 0] ?? 0;
      const stay = isContinuation(byte);
      let carry = 1;
      for (let word = 0; word < words; word++) {
        const before = state[word] ?? 0;
        state[word] =
          (((before << 1) | carry) & (accepts[byte * words + word] ?? 0)) |
          (stay ? before & (stays[word] ?? 0) : 0);
        carry = before >>> 31;
      }
      if (((state[words - 1] ?? 0) & final) !== 0) {
        while (++index < end && isContinuation(bytes[index]));
        return index;
      }
    }
    return -1;
  };
}

/** Where the segment ends if it stands at `start`, or -1. */
function matchForward(
  segment: Segment,
  bytes: Uint8Array,
  start: number,
  end: number,
  foldOf: Uint8Array,
): number {
  let index = start;
  for (const item of segment) {
    if (index >= end) return -1;
    if (item !== ANY) {
      if (foldOf[bytes[index++] ?? 0] !== item) return -1;
    } else while (++index < end && isContinuation(bytes[index]));
  }
  return index;
}

/** Whether the segment stands at `end`, starting no earlier than `start`. */
function matchBackward(
  segment: Segment,
  bytes: Uint8Array,
  start: number,
  end: number,
  foldOf: Uint8Array,
): boolean {
  let index = end;
  for (let item = segment.length - 1; item >= 0; item--) {
    if (index <= start) return false;
    if (segment[item] !== ANY) {
      if (foldOf[bytes[--index] ?? 0] !== segment[item]) return false;
    } else while (--index > start && isContinuation(bytes[index]));
  }
  return true;
}

/** The segments of a pattern, or `undefined` where PostgreSQL raises. */
function parsePattern(pattern: string): readonly Segment[] | undefined {
  const segments: number[][] = [];
  let segment: number[] = [];
  let text = "";
  const flush = () => {
    segment.push(...needleOf(text, true));
    text = "";
  };
  for (let index = 0; index < pattern.length; index++) {
    const unit = pattern[index] ?? "";
    if (unit === BACKSLASH) {
      const escaped = pattern[++index];
      if (escaped === undefined) return undefined;
      text += escaped;
    } else if (unit === "%") {
      flush();
      segments.push(segment);
      segment = [];
    } else if (unit === "_") {
      flush();
      segment.push(ANY);
    } else text += unit;
  }
  flush();
  segments.push(segment);
  return segments;
}

/**
 * Whether `pattern` is one `ILIKE` takes: it does not end in a lone `\\`.
 * Validation calls this on the page's main thread, so it leaves the matcher
 * out of that bundle.
 */
export function isIlikePattern(pattern: string): boolean {
  let backslashes = 0;
  while (pattern[pattern.length - 1 - backslashes] === BACKSLASH) backslashes++;
  return backslashes % 2 === 0;
}

type FoldedTest = (
  bytes: Uint8Array,
  start: number,
  end: number,
  foldOf: Uint8Array,
) => boolean;

function segmentsTest(segments: readonly Segment[]): FoldedTest {
  const [first = [], ...rest] = segments;
  const last = rest.pop();
  if (last === undefined)
    return (bytes, start, end, foldOf) =>
      matchForward(first, bytes, start, end, foldOf) === end;
  const searches = rest
    .filter((segment) => segment.length > 0)
    .map((segment) =>
      segment.includes(ANY)
        ? bitParallelSearch(segment)
        : literalSearch(Uint8Array.from(segment)),
    );
  return (bytes, start, end, foldOf) => {
    let from = matchForward(first, bytes, start, end, foldOf);
    for (const search of searches) {
      if (from < 0) return false;
      from = search(bytes, from, end, foldOf);
    }
    return from >= 0 && matchBackward(last, bytes, from, end, foldOf);
  };
}

/** Folds each value, or compares it where it lies when it is all ASCII. */
function foldingTest(test: FoldedTest): TextTest {
  return (bytes, start, end) => {
    let index = start;
    while (index < end && (bytes[index] ?? 0) < 0x80) index++;
    if (index === end) return test(bytes, start, end, LOWER);
    const folded = fold(bytes, start, end);
    return test(folded, 0, folded.length, SAME);
  };
}

/** The predicate as a test of a value's UTF-8 bytes. */
export function compileTextTest(
  operator: TextOperator,
  text: string,
  ignoreCase: boolean,
): TextTest {
  // PostgreSQL text holds no lone surrogate.
  if (!text.isWellFormed()) return () => false;
  if (operator === "ilike") {
    const segments = parsePattern(text);
    if (!segments) throw new TypeError("the pattern ends in a lone backslash");
    return foldingTest(segmentsTest(segments));
  }
  const literal = Array.from(needleOf(text, ignoreCase));
  const test = segmentsTest(
    operator === "contains" ? [[], literal, []] : [literal, []],
  );
  return ignoreCase
    ? foldingTest(test)
    : (bytes, start, end) => test(bytes, start, end, SAME);
}
