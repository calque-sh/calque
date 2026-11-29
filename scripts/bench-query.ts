/// <reference lib="dom" />
/** The post-load query: one interaction with the loaded page, timed from the input event to a stable paint of its result. */
import { mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { Capture, framesRecord, judgementRecord } from "./bench-capture.ts";
import type { Run } from "./bench-context.ts";
import {
  frameClockCheck,
  type Roi,
  judgeStablePaint,
  mapEpochSecondsToMonotonicMilliseconds,
  settle,
  STABLE_PAINT_RULE,
} from "./bench-frames.ts";
import { hrtimeMs, rereadHostSleep } from "./bench-host.ts";
import {
  type EventCount,
  eventCountsText,
  GROUP_VIEW,
  QUERY_VIEW,
  type QueryExpectation,
} from "./bench-oracle.ts";
import {
  type GridReading,
  readGridView,
  readPageState,
  reportedError,
} from "./bench-page.ts";
import { probeInvalidity } from "./bench-samples.ts";
import type { Verdict } from "./bench-results.ts";
import {
  DriftAtChanges,
  HOLD_MARGIN_MS,
  readWallDriftMs,
  type Session,
} from "./bench-session.ts";
import { delay } from "./demo-process.ts";

/** How long the page has to show the query's result before the sample is a `DNC`. */
const QUERY_TIMEOUT_MS = 60_000;

/** How long the restarted screencast has to present its first frame. */
const FIRST_FRAME_TIMEOUT_MS = 10_000;

/** How long the grid's accessibility table has to catch up with the painted result. */
const GRID_READ_TIMEOUT_MS = 10_000;

/**
 * How far the input event's stamp, mapped onto Chrome's monotonic clock, may
 * lie outside the runner's calls that made it.
 */
const INPUT_STAMP_TOLERANCE_MS = 5;

/**
 * How far inside the grid panel the pictures judged begin. The panel's own
 * border is antialiased differently from one run to the next at the edge of a
 * repaint, by a few pixels, so the rows and controls inside it are judged.
 */
const PANEL_INSET_PX = 12;

/** Which of the page's globals holds the first input event's wall-clock stamp. */
const INPUT_STAMP = "__benchInputAt";

/**
 * Why a settled grid is not what PostgreSQL says the query returns, or
 * nothing: the controls, the total, and the ids in view against the first ids
 * of PostgreSQL's sorted matches.
 */
export function queryProblems(
  expected: QueryExpectation,
  grid: GridReading | null,
): string[] {
  if (grid === null) return ["the grid shows no result"];
  const problems: string[] = [];
  if (
    grid.view.level !== QUERY_VIEW.level ||
    grid.view.sort !== QUERY_VIEW.sort
  )
    problems.push(
      `the grid's controls read ${grid.view.level} and ${grid.view.sort}, not ${QUERY_VIEW.level} and ${QUERY_VIEW.sort}`,
    );
  if (grid.rows !== expected.rows)
    problems.push(
      `the grid shows ${String(grid.rows)} matches and PostgreSQL holds ${String(expected.rows)}`,
    );
  if (grid.top !== 0)
    problems.push(`the grid is scrolled to row ${String(grid.top)}, not 0`);
  if (grid.ids.length === 0 || grid.ids.length > expected.ids.length)
    problems.push(
      `the grid shows ${String(grid.ids.length)} ids and PostgreSQL was asked for ${String(expected.ids.length)}`,
    );
  else if (grid.ids.some((id, index) => id !== expected.ids[index]))
    problems.push("the ids in view differ from PostgreSQL's newest errors");
  return problems;
}

/**
 * The reasons a query sample is `INVALID_RUN`: a probe's, and the input
 * event's stamp lying outside the calls that issued it.
 */
export function queryInvalidity(
  judgement: Parameters<typeof probeInvalidity>[0],
  checks: Parameters<typeof probeInvalidity>[1] & {
    readonly inputAtMs: number | null;
    readonly calledAtMs: number;
    readonly returnedAtMs: number;
  },
) {
  const { inputAtMs, calledAtMs, returnedAtMs, ...probe } = checks;
  return [
    ...probeInvalidity(judgement, probe),
    ...(inputAtMs !== null &&
    inputAtMs >= calledAtMs - INPUT_STAMP_TOLERANCE_MS &&
    inputAtMs <= returnedAtMs + INPUT_STAMP_TOLERANCE_MS
      ? []
      : [
          {
            reason:
              "the input event's stamp lies outside the calls that made it",
            instrument: true,
          },
        ]),
  ];
}

/** One timed interaction's outcome. */
interface Interaction {
  readonly verdict: Verdict;
  /** The input event to the stable paint of the result, or null. */
  readonly ms: number | null;
  readonly failure: string | null;
  readonly problems: readonly string[];
  /** The settled picture of the region judged, which the reference pass keeps. */
  readonly settled: string | null;
  /** The whole viewport's last picture, which a next interaction starts from. */
  readonly lastFull: string | null;
  readonly record: Readonly<Record<string, unknown>>;
}

export interface QueryOutcome {
  readonly verdict: Verdict;
  /** The input event to the stable paint of the result, or null. */
  readonly queryMs: number | null;
  readonly failure: string | null;
  readonly problems: readonly string[];
  /** The settled picture of the grid, which the reference pass keeps. */
  readonly settledGrid: string | null;
  /** The whole viewport's last picture, which the group starts from. */
  readonly lastFull: string | null;
  readonly record: Readonly<Record<string, unknown>>;
}

export interface GroupOutcome {
  readonly verdict: Verdict;
  /** The input event to the stable paint of the events chart, or null. */
  readonly groupMs: number | null;
  readonly failure: string | null;
  readonly problems: readonly string[];
  /** The settled picture of the chart's column, which the reference pass keeps. */
  readonly settledChart: string | null;
  readonly record: Readonly<Record<string, unknown>>;
}

/** What an interaction does to the page, judges it by and reads after. */
interface InteractionSpec<Reading> {
  /** The sample's record name, which names the frames the interaction saves. */
  readonly name: string;
  /** The record's keys for the interaction's time and for what it read. */
  readonly msKey: string;
  readonly readingKey: string;
  /** What the interaction sets, as its record names it. */
  readonly view: Readonly<Record<string, unknown>>;
  /** The region whose pictures are judged. */
  readonly roi: Roi;
  /** The whole viewport's picture the page must still show before it. */
  readonly before: string;
  /** The region's picture of the result, or null in the reference pass. */
  readonly reference: string | null;
  readonly sessionClockPassed: boolean;
  act(page: Session["page"]): Promise<void>;
  read(page: Session["page"]): Promise<Reading>;
  problems(reading: Reading): string[];
  readingRecord(reading: Reading): unknown;
}

/** `rect`'s inside, `PANEL_INSET_PX` in from every edge. */
function inset(roi: Roi): Roi {
  return {
    x: roi.x + PANEL_INSET_PX,
    y: roi.y + PANEL_INSET_PX,
    width: roi.width - 2 * PANEL_INSET_PX,
    height: roi.height - 2 * PANEL_INSET_PX,
  };
}

/**
 * Sets the grid's Level control to `error` and its Order control to newest
 * first, on a page that has painted its working set completely, and times the
 * first presented frame that shows the result and stays uncontradicted for
 * the hold window, from the first `input` event's own stamp.
 *
 * A screencast of its own runs for the query: the cold sample's stopped when
 * its sample ended. Frames are compared by the inside of the grid panel alone. With no `reference`, the picture the
 * page settles on is kept as the reference for later samples and nothing is
 * timed against it.
 */
export async function queryPage(
  run: Run,
  session: Session,
  options: {
    readonly name: string;
    readonly expected: QueryExpectation;
    /** The grid panel's region; the pictures judged are of its inside. */
    readonly gridRoi: Roi;
    /** The cold paint, which the page must still show before the query. */
    readonly before: string;
    /** The inside's picture of the result, or null in the reference pass. */
    readonly reference: string | null;
    readonly sessionClockPassed: boolean;
  },
): Promise<QueryOutcome> {
  const outcome = await interact(run, session, {
    name: options.name,
    msKey: "query_ms",
    readingKey: "grid",
    view: QUERY_VIEW,
    roi: inset(options.gridRoi),
    before: options.before,
    reference: options.reference,
    sessionClockPassed: options.sessionClockPassed,
    act: async (page) => {
      await page.selectOption("select[data-control=level]", QUERY_VIEW.level);
      await page.selectOption("select[data-control=sort]", QUERY_VIEW.sort);
    },
    read: (page) => readGridView(page),
    problems: (grid) => queryProblems(options.expected, grid),
    readingRecord: (grid) =>
      grid === null ? null : { ...grid, ids: grid.ids.length },
  });
  return {
    verdict: outcome.verdict,
    queryMs: outcome.ms,
    failure: outcome.failure,
    problems: outcome.problems,
    settledGrid: outcome.settled,
    lastFull: outcome.lastFull,
    record: outcome.record,
  };
}

/**
 * Why the events chart is not what PostgreSQL counts, or nothing: the Chart
 * control's grouping, and every level's events in each project.
 */
export function groupProblems(
  expected: QueryExpectation,
  chart: {
    readonly grouping: unknown;
    readonly counts: readonly EventCount[] | null;
  },
): string[] {
  const problems: string[] = [];
  if (chart.grouping !== GROUP_VIEW.chart)
    problems.push(
      `the Chart control reads ${String(chart.grouping)}, not ${GROUP_VIEW.chart}`,
    );
  if (chart.counts === null) problems.push("the chart shows no event counts");
  else if (
    eventCountsText(chart.counts) !== eventCountsText(expected.eventCounts)
  )
    problems.push("the chart differs from the events' GROUP BY level, project");
  return problems;
}

/** The Chart control's grouping and the events chart's segments, as the page's probe reports them. */
function readEventChart(page: Session["page"]) {
  return page.evaluate(() => {
    const probe = (
      globalThis as unknown as {
        __incidents?: { eventChart?: unknown };
      }
    ).__incidents;
    const select = document.querySelector<HTMLSelectElement>(
      "select[data-control=chart]",
    );
    return {
      grouping: select?.value ?? null,
      counts: (probe?.eventChart ?? null) as
        { level: string; project: string; count: number }[] | null,
    };
  });
}

/**
 * After the query, sets the Chart control to the events' counts by level and
 * project and times the first presented frame of the chart's column that
 * shows them and stays uncontradicted for the hold window, as `queryPage`
 * times the grid.
 */
export async function groupPage(
  run: Run,
  session: Session,
  options: {
    readonly name: string;
    readonly expected: QueryExpectation;
    /** The chart's column, beside the grid; the pictures judged are of its inside. */
    readonly chartRoi: Roi;
    /** The query's last picture, which the page must still show before the group. */
    readonly before: string;
    readonly reference: string | null;
    readonly sessionClockPassed: boolean;
  },
): Promise<GroupOutcome> {
  const outcome = await interact(run, session, {
    name: options.name,
    msKey: "group_ms",
    readingKey: "chart",
    view: GROUP_VIEW,
    roi: inset(options.chartRoi),
    before: options.before,
    reference: options.reference,
    sessionClockPassed: options.sessionClockPassed,
    act: async (page) => {
      await page.selectOption("select[data-control=chart]", GROUP_VIEW.chart);
    },
    read: (page) => readEventChart(page),
    problems: (chart) => groupProblems(options.expected, chart),
    readingRecord: (chart) => ({
      grouping: chart.grouping,
      segments: chart.counts?.length ?? null,
    }),
  });
  return {
    verdict: outcome.verdict,
    groupMs: outcome.ms,
    failure: outcome.failure,
    problems: outcome.problems,
    settledChart: outcome.settled,
    record: outcome.record,
  };
}

async function interact<Reading>(
  run: Run,
  session: Session,
  spec: InteractionSpec<Reading>,
): Promise<Interaction> {
  const { page } = session;
  const capture = new Capture(session.cdp, run.hasher, spec.roi, true, () =>
    session.network.frameOffsetSeconds(),
  );
  const saveFrame = (file: string): string | null => {
    const png = capture.lastPng();
    if (png === null) return null;
    const directory = join(run.directory, "frames");
    mkdirSync(directory, { recursive: true });
    writeFileSync(join(directory, file), png);
    return `frames/${file}`;
  };
  const errorsBefore = session.pageErrors.length;
  const quietMs = STABLE_PAINT_RULE.holdWindowMilliseconds + HOLD_MARGIN_MS;
  const fail = async (failure: string): Promise<Interaction> => ({
    verdict: "DNC",
    ms: null,
    failure,
    problems: [],
    settled: null,
    lastFull: null,
    record: {
      verdict: "DNC",
      failure,
      framesSeen: framesRecord(capture.prefix().slice(-5)),
      lastFrame: saveFrame(`${spec.name}-${spec.readingKey}-last-frame.png`),
      [spec.readingKey]: await spec
        .read(page)
        .then((reading) => spec.readingRecord(reading))
        .catch(() => null),
    },
  });
  try {
    await capture.start();
    const firstFrameBy = hrtimeMs() + FIRST_FRAME_TIMEOUT_MS;
    while (!(capture.complete && capture.prefix().length > 0)) {
      if (hrtimeMs() > firstFrameBy)
        return await fail("the restarted screencast presented no frame");
      await delay(10);
    }
    const first = capture.prefix().at(-1);
    if (first?.full !== spec.before || !first.grid)
      return await fail("the page no longer showed its complete paint");
    const beforeRegion = first.grid;
    const driftAtLoadMs = await readWallDriftMs(page);
    await page.evaluate((name) => {
      const target = globalThis as unknown as Record<string, number | null>;
      target[name] = null;
      document.addEventListener(
        "input",
        (event) => {
          target[name] ??= performance.timeOrigin + event.timeStamp;
        },
        { capture: true, once: false },
      );
    }, INPUT_STAMP);
    const wallShiftMs = (await readWallDriftMs(page)) - driftAtLoadMs;
    session.network.wallShiftMs = wallShiftMs;
    const signalsBefore = capture.signals.length;
    const drift = new DriftAtChanges(
      () => readWallDriftMs(page),
      capture.prefix(),
    );
    rereadHostSleep();
    const calledAtMs = hrtimeMs();
    await spec.act(page);
    const returnedAtMs = hrtimeMs();
    const stamp = await page.evaluate(
      (name) =>
        (globalThis as unknown as Record<string, number | null>)[name] ?? null,
      INPUT_STAMP,
    );
    const offset = session.network.monotonicMinusEpochSeconds;
    const inputAtMs =
      stamp === null || offset === null
        ? null
        : mapEpochSecondsToMonotonicMilliseconds(stamp / 1_000, offset);
    const fromMs = inputAtMs ?? calledAtMs;
    let reference = spec.reference;
    let matchSeenAt: number | null = null;
    // The reference pass settles on no picture before the page reads as the
    // result: a page whose waiting picture holds still for the hold window
    // would otherwise make that picture the reference.
    let resultSeenAt: number | null = null;
    for (;;) {
      await delay(20);
      await drift.observe(capture.prefix());
      const now = hrtimeMs();
      const frames = capture.prefix();
      if (reference === null) {
        if (resultSeenAt === null) {
          const reading = await spec.read(page).catch(() => null);
          if (reading !== null && spec.problems(reading).length === 0)
            resultSeenAt = now;
        }
        const state = settle(
          frames,
          "grid",
          beforeRegion,
          fromMs,
          now,
          quietMs,
        );
        if (
          state.settled &&
          capture.complete &&
          resultSeenAt !== null &&
          now - resultSeenAt >= quietMs
        ) {
          reference = state.reference;
          break;
        }
      } else {
        const seen = judgeStablePaint(frames, "grid", reference, { fromMs });
        if (seen.matchMs !== null) {
          matchSeenAt ??= now;
          if (now - matchSeenAt >= quietMs && capture.complete) break;
        }
      }
      if (now - calledAtMs > QUERY_TIMEOUT_MS)
        return await fail(
          `no frame showed the result within ${String(QUERY_TIMEOUT_MS)} ms of the input`,
        );
    }
    await capture.stop();
    if (spec.reference === null)
      saveFrame(`${spec.name}-${spec.readingKey}.png`);
    const window = capture
      .prefix()
      .filter((frame) => frame.timestampMs >= fromMs);
    const signals = capture.signals
      .slice(signalsBefore)
      .map((entry) => entry.signal);
    const judgement = judgeStablePaint(window, "grid", reference, {
      fromMs,
      signals,
    });
    const match = window.find(
      (frame) => frame.timestampMs === judgement.matchMs,
    );
    const wallDriftMs =
      ((match && drift.after(match.receivedMs)) ??
        (await readWallDriftMs(page))) -
      driftAtLoadMs -
      wallShiftMs;
    const frameClock = frameClockCheck(window);
    let reading = await spec.read(page);
    const readBy = hrtimeMs() + GRID_READ_TIMEOUT_MS;
    while (spec.problems(reading).length > 0 && hrtimeMs() < readBy) {
      await delay(100);
      reading = await spec.read(page);
    }
    const problems = spec.problems(reading);
    const error = reportedError(
      await readPageState(page),
      session.pageErrors.slice(errorsBefore),
    );
    const invalid = queryInvalidity(judgement, {
      sessionClockPassed: spec.sessionClockPassed,
      frameClockPassed: frameClock.passed,
      wallDriftMs,
      hostSleptMs: rereadHostSleep(),
      inputAtMs,
      calledAtMs,
      returnedAtMs,
    });
    const verdict: Verdict =
      error !== null
        ? "DNC"
        : problems.length > 0
          ? "INCORRECT"
          : invalid.length > 0
            ? "INVALID_RUN"
            : judgement.matchMs === null
              ? "DNC"
              : "PASS";
    const ms = judgement.matchMs === null ? null : judgement.matchMs - fromMs;
    return {
      verdict,
      ms,
      failure: error,
      problems,
      settled: reference,
      lastFull: capture.prefix().at(-1)?.full ?? null,
      record: {
        verdict,
        failure: error,
        problems,
        invalid: invalid.map((entry) => entry.reason),
        [spec.msKey]: ms,
        view: spec.view,
        calledAtMs,
        returnedAtMs,
        inputAtMs,
        wallShiftMs,
        wallDriftMs,
        frameClock,
        judgement: judgementRecord(judgement),
        [spec.readingKey]: spec.readingRecord(reading),
        frames: framesRecord(window),
      },
    };
  } finally {
    await capture.stop().catch(() => []);
  }
}
