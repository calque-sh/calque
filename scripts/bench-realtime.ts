/// <reference lib="dom" />
/** The realtime session: the load, the probes, the final oracle and the background clients. */
import { randomInt } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import type { Page } from "playwright";
import {
  BackgroundClients,
  type BackgroundReport,
  type BootstrapStart,
} from "./bench-background.ts";
import type { CalqueServer } from "./bench-calque.ts";
import { type CgroupSpan, containerSpans } from "./bench-candidate.ts";
import { framesRecord, judgementRecord } from "./bench-capture.ts";
import {
  judgeShaping,
  type KernelShapingWitness,
  loadTransactionsPerSecond,
  shapingFloorMs,
  shapingLine,
  type ShapingWitness,
  unshapedFailure,
} from "./bench-conditions.ts";
import {
  candidateContainers,
  referenceOf,
  type Run,
  showPage,
} from "./bench-context.ts";
import {
  frameClockCheck,
  judgeStablePaint,
  mapEpochSecondsToMonotonicMilliseconds,
  settle,
  STABLE_PAINT_RULE,
} from "./bench-frames.ts";
import {
  hrtimeMs,
  processCpuSeconds,
  readEnvironment,
  rereadHostSleep,
} from "./bench-host.ts";
import { BootstrapProbe } from "./bench-bootstrap-probe.ts";
import { NetworkMemoryVoid } from "./bench-network-memory.ts";
import {
  BENCH_ROW_COUNTS,
  chartText,
  LOAD_ROW_CHANGES_PER_TRANSACTION,
  loadTransactionSql,
  type OracleResult,
  pageOracle,
  probeBenchIndex,
  probeInsertSql,
  probeSessionSql,
  readSourceState,
} from "./bench-oracle.ts";
import { bootstrapElement, PAGE_ROOT } from "./bench-page-server.ts";
import {
  artifactRetryMarks,
  type BenchWindow,
  type Engagement,
  engagementLine,
  type EngagementStart,
  longTaskSummary,
  oraclePage,
  type PageFacts,
  type PageWrite,
  pageWriteProblems,
  pageWritesLine,
  readEngagement,
  readGridRows,
  readPageFacts,
  readPageState,
  readPageWrites,
  readPublications,
  reportedError,
  startEngagement,
  startPageWrites,
  stopPageWrites,
} from "./bench-page.ts";
import { PsqlSession, runSql } from "./bench-postgres.ts";
import { PROFILED_PROBES, startProfile, stopProfile } from "./bench-profile.ts";
import { log, writeRecord } from "./bench-record.ts";
import {
  achievedTransactionsPerSecond,
  type Verdict,
} from "./bench-results.ts";
import {
  probeInvalidity,
  reachedMs,
  type Retaken,
  RETAKES,
  type TakenSample,
  takeSamples,
} from "./bench-samples.ts";
import {
  MONITOR_INTERVAL_MS,
  type MonitorSources,
  RealtimeMonitor,
  SLOT_LAG_SQL,
} from "./bench-sampling.ts";
import {
  awaitStablePaint,
  type ClockCheck,
  clockCheck,
  closeSession,
  DriftAtChanges,
  HOLD_MARGIN_MS,
  navigate,
  openSession,
  readWallDriftMs,
  type Session,
  shapeNetwork,
  shapingWitness,
} from "./bench-session.ts";
import { type UnderLoadResult, underLoadSamples } from "./bench-under-load.ts";
import {
  type BurstOutcome,
  Bursts,
  BURST_VISITS_UNDER_LOAD,
} from "./bench-burst.ts";
import { delay } from "./demo-process.ts";

const PROBE_TIMEOUT_MS = 30_000;

const PROBE_START_SPREAD_MS = 1_000;

const LOAD_SESSIONS = 2;

const LOAD_OUTSTANDING = 40;

/** Quiet time before the final oracle reads a page the load was changing. */
const PUBLICATION_QUIET_MS = 2_000;

/** How long the page may keep publishing after the load stops. */
const DRAIN_TIMEOUT_MS = 60_000;

/** The background writer: `transactionsPerSecond` over two sessions. */
export class LoadWriter {
  readonly #sessions: PsqlSession[];
  readonly #transactionsPerSecond: number;
  #issued = 0;
  #completed = 0;
  #startedMs = 0;
  #firstCompletedMs = 0;
  #lastCompletedMs = 0;
  #timer: NodeJS.Timeout | undefined;
  readonly #outstanding = new Set<Promise<void>>();
  readonly failures: string[] = [];

  constructor(environment: NodeJS.ProcessEnv, transactionsPerSecond: number) {
    this.#transactionsPerSecond = transactionsPerSecond;
    this.#sessions = Array.from(
      { length: LOAD_SESSIONS },
      (_, index) => new PsqlSession(environment, `bench-load-${String(index)}`),
    );
  }

  start(): void {
    this.#startedMs = hrtimeMs();
    this.#timer = setInterval(() => this.#tick(), 5);
  }

  get issued(): number {
    return this.#issued;
  }

  get completed(): number {
    return this.#completed;
  }

  #tick(): void {
    const due = Math.floor(
      ((hrtimeMs() - this.#startedMs) * this.#transactionsPerSecond) / 1_000,
    );
    while (
      this.#issued < due &&
      this.#issued - this.#completed < LOAD_OUTSTANDING
    ) {
      const n = this.#issued;
      this.#issued += 1;
      const session = this.#sessions[n % this.#sessions.length];
      if (!session) return;
      const done: Promise<void> = session
        .run(loadTransactionSql(n), `bench-load-${String(n)}`)
        .then(
          () => {
            this.#completed += 1;
            this.#lastCompletedMs = hrtimeMs();
            if (this.#completed === 1)
              this.#firstCompletedMs = this.#lastCompletedMs;
          },
          (error: unknown) => {
            this.failures.push(
              error instanceof Error ? error.message : String(error),
            );
          },
        )
        .finally(() => this.#outstanding.delete(done));
      this.#outstanding.add(done);
    }
  }

  async stop() {
    if (this.#timer) clearInterval(this.#timer);
    await Promise.all(this.#outstanding);
    await Promise.all(this.#sessions.map((session) => session.close()));
    const transactionsPerSecond = achievedTransactionsPerSecond(
      this.#completed,
      this.#firstCompletedMs,
      this.#lastCompletedMs,
    );
    return {
      issued: this.#issued,
      completed: this.#completed,
      // After the writer's start, so either estimator can be recomputed.
      firstCommitMs:
        this.#completed > 0 ? this.#firstCompletedMs - this.#startedMs : null,
      lastCommitMs:
        this.#completed > 0 ? this.#lastCompletedMs - this.#startedMs : null,
      transactionsPerSecond,
      rowChangesPerSecond:
        transactionsPerSecond === null
          ? null
          : transactionsPerSecond * LOAD_ROW_CHANGES_PER_TRANSACTION,
      failures: [...this.failures],
    };
  }
}

interface ProbeResult {
  readonly verdict: Verdict;
  readonly upperMs: number | null;
}

interface RealtimeResult {
  readonly probes: readonly ProbeResult[];
  /** The probes taken again, each under its own number. */
  readonly retaken: readonly Retaken[];
  readonly artifactRetryMarks: readonly string[];
  readonly peakRssBytes: number | null;
  readonly longestTaskMs: number | null;
  readonly rowChangesPerSecond: number | null;
  readonly finalOracle: OracleResult | null;
  readonly finalProblems: readonly string[];
  /** Why the final oracle did not run or did not settle: its `DNC`. */
  readonly finalFailure: string | null;
  /** The shaping witness, null if the session ended before it. */
  readonly shaping: ShapingWitness | KernelShapingWitness | null;
  /**
   * Why the probes may not have run under `--network`: an instrument
   * failure, kept apart so that the final oracle still runs and the probes
   * keep their verdicts, and failing the run all the same.
   */
  readonly shapingFailure: string | null;
  /** The change requests against the publications, null if not read. */
  readonly engagement: Engagement | null;
  /**
   * Why the network memory guard voided the session's probes and stopped
   * the background clients, or null.
   */
  readonly voidReason: string | null;
  /** `--cold-under-load`'s first visits, taken after the probes. */
  readonly underLoad: readonly UnderLoadResult[];
  /** A candidate's containers' and PostgreSQL's use under the load, or null. */
  readonly containerCpu: {
    readonly wallMs: number;
    readonly containers: readonly CgroupSpan[];
  } | null;
}

/** The realtime session's half of a run's pass: its final state and its link. */
export function realtimePasses(
  realtime: Pick<RealtimeResult, "finalFailure" | "shapingFailure">,
): boolean {
  return realtime.finalFailure === null && realtime.shapingFailure === null;
}

/** A monitor over the live session: the page, `calque dev` and PostgreSQL. */
function liveMonitorSources(
  page: Page,
  metricsEndpoint: string | null,
  writer: LoadWriter,
  psql: PsqlSession,
): MonitorSources {
  let queries = 0;
  return {
    load: () => ({ issued: writer.issued, completed: writer.completed }),
    publications: () => readPublications(page),
    metrics: async () => {
      // A service candidate's server has no calque metrics to read.
      if (metricsEndpoint === null) return "";
      const response = await fetch(`${metricsEndpoint}/metrics`, {
        signal: AbortSignal.timeout(MONITOR_INTERVAL_MS),
      });
      if (!response.ok)
        throw new Error(`/metrics answered ${String(response.status)}`);
      return await response.text();
    },
    slots: () => {
      queries += 1;
      return psql.query(SLOT_LAG_SQL, `bench-monitor-${String(queries)}`);
    },
  };
}

export async function realtimeSession(run: Run): Promise<RealtimeResult> {
  const reference = referenceOf(run);
  const expected = reference.full;
  // Null for a service candidate, which has no calque to scrape or follow.
  const server = run.server;
  if (!reference.grid || !run.source || (server === null && !run.candidate))
    throw new Error("the realtime session needs the run's reference");
  const calque = (purpose: string): CalqueServer => {
    if (server === null) throw new Error(`${purpose} needs calque dev`);
    return server;
  };
  const startedAtMs = Date.now();
  const before = readEnvironment(run.postgres);
  showPage(run);
  const session = await openSession(run, false);
  const probes: ProbeResult[] = [];
  const probeRecords: object[] = [];
  const retaken: Retaken[] = [];
  const underLoad: UnderLoadResult[] = [];
  let clock: ClockCheck | null = null;
  let wallDriftAtLoadMs: number | null = null;
  let load: Awaited<ReturnType<LoadWriter["stop"]>> | null = null;
  let loadStoppedMs: number | null = null;
  let drain: PublicationDrain | null = null;
  let monitor: RealtimeMonitor | null = null;
  let monitorPsql: PsqlSession | null = null;
  let probesStoppedAfter: number | null = null;
  let facts: PageFacts | null = null;
  let finalOracle: OracleResult | null = null;
  const finalProblems: string[] = [];
  let finalFailure: string | null = null;
  let sessionFailure: string | null = null;
  let shaping: ShapingWitness | KernelShapingWitness | null = null;
  let shapingFailure: string | null = null;
  let engagement: Engagement | null = null;
  let pageWrites: PageWrite[] | null = null;
  let background: BackgroundClients | null = null;
  let backgroundReport: BackgroundReport | null = null;
  let burstOutcomes: BurstOutcome[] = [];
  let walAtLoadStart: WalReading | null = null;
  let walAtLoadStop: WalReading | null = null;
  let backgroundFailure: string | null = null;
  const voiding: { reason: string | null } = { reason: null };
  const voided = (reason: string) => {
    if (voiding.reason !== null) return;
    voiding.reason = reason;
    log(`void: ${reason}; the background clients were stopped`);
  };
  let calqueCpu: {
    readonly seconds: number;
    readonly wallMs: number;
  } | null = null;
  /** The candidate's containers' and PostgreSQL's use from the load's start to its stop. */
  let containerCpu: {
    readonly wallMs: number;
    readonly containers: readonly CgroupSpan[];
  } | null = null;
  try {
    const beforeGotoMs = await navigate(run, session);
    const loadFailure = await awaitStablePaint(session, expected);
    clock = clockCheck(session, beforeGotoMs, session.capture.prefix());
    wallDriftAtLoadMs = await readWallDriftMs(session.page);
    await session.cdp.send("Network.disable");
    await shapeNetwork(run, session);
    if (loadFailure) sessionFailure = `the page did not load: ${loadFailure}`;
    if (loadFailure) {
      const page = await session.page
        .evaluate(() => {
          const probe = (globalThis as unknown as BenchWindow).__incidents;
          return probe
            ? {
                status: probe.status,
                error: probe.error,
                statusLog: probe.statusLog ?? null,
                coldLoad: probe.coldLoad,
                gridRows: probe.grid?.rows ?? null,
                publications: probe.publications,
              }
            : null;
        })
        .catch((error: unknown) => String(error));
      const frames = session.capture.prefix();
      writeRecord(run, "realtime-0-no-present", {
        page,
        expected,
        frames: frames.length,
        complete: session.capture.complete,
        documentTimestampMs: session.network.documentTimestampMs,
        lastFrames: frames.slice(-5),
      });
      await session.page
        .screenshot({
          path: join(run.directory, "samples", "realtime-0-no-present.png"),
        })
        .catch(() => undefined);
    }
    if (sessionFailure === null) {
      const writer = new LoadWriter(
        run.sourceEnvironment,
        loadTransactionsPerSecond(run.options),
      );
      const prober = new PsqlSession(run.sourceEnvironment, "bench-probe");
      const setup = probeSessionSql(run.options.dataset);
      if (setup.length > 0) await prober.run(setup, "bench-probe-setup");
      if (run.tap !== null)
        runSql(
          "ALTER SYSTEM SET track_wal_io_timing = on;\nSELECT pg_reload_conf();\n",
          run.adminEnvironment,
        );
      if (run.options.backgroundClients !== undefined) {
        log(
          `starting ${String(run.options.backgroundClients)} background clients`,
        );
        try {
          background = await BackgroundClients.start({
            clients: run.options.backgroundClients,
            observers: BACKGROUND_OBSERVERS,
            start: backgroundStart(run, calque("background clients")),
            ...(run.options.backgroundQos === undefined
              ? {}
              : { qos: run.options.backgroundQos }),
            onVoid: voided,
          });
          log(backgroundReadyLine(background.ready));
        } catch (error) {
          if (!(error instanceof NetworkMemoryVoid)) throw error;
          voided(error.reason);
        }
      }
      monitorPsql = new PsqlSession(run.adminEnvironment, "bench-monitor");
      monitor = new RealtimeMonitor(
        liveMonitorSources(
          session.page,
          server?.metricsEndpoint ?? null,
          writer,
          monitorPsql,
        ),
      );
      monitor.start();
      const bootstraps =
        run.options.bootstrapProbe === undefined
          ? null
          : BootstrapProbe.start(
              connectionOf(run),
              `${calque("--bootstrap-probe").endpoint}/`,
              bootstrapElement(
                readFileSync(join(PAGE_ROOT, "index.html"), "utf8"),
              ).requiredTables,
              run.options.bootstrapProbe,
            );
      const cpuStart = {
        seconds:
          server?.pid == null ? null : await processCpuSeconds(server.pid),
        ms: hrtimeMs(),
      };
      if (run.tap !== null) walAtLoadStart = readWal(run);
      writer.start();
      const loadStartedMs = hrtimeMs();
      const clockPassed = clock.passed;
      const driftAtLoad = wallDriftAtLoadMs;
      let engagementStart: EngagementStart | null = null;
      let profiling = false;
      try {
        engagementStart = await startEngagement(session.page);
        if (run.options.pageWrites !== undefined)
          await startPageWrites(session.page, run.options.pageWrites);
        const ran = await takeSamples(
          {
            warmups: run.plan.probeWarmups,
            judged: run.plan.probes,
            retakes: RETAKES,
            valueMs: (
              record: TakenSample & { readonly reached_ms: number | null },
            ) => record.reached_ms,
          },
          async (k) => {
            if (voiding.reason !== null)
              throw new NetworkMemoryVoid(voiding.reason);
            if (run.options.diagnostic && k === run.plan.probeWarmups) {
              await startProfile(session);
              profiling = true;
            }
            const record = await probe(
              run,
              session,
              prober,
              k,
              clockPassed,
              driftAtLoad,
            );
            if (
              profiling &&
              (record.timedOut ||
                k === run.plan.probeWarmups + PROFILED_PROBES - 1)
            ) {
              profiling = false;
              await stopProfile(run, session);
            }
            if (!record.timedOut) await delay(250);
            return record;
          },
          (record, { n, warmup, slot, retake }) => {
            probeRecords.push({
              ...record,
              invalid: record.invalid.map((entry) => entry.reason),
              retaken: retake !== null,
              warmup,
            });
            const upperMs = record.commit_to_stable_paint_ms;
            if (slot !== null && retake)
              retaken.push({
                n,
                slot,
                reasons: retake,
                valueMs: record.reached_ms,
              });
            log(
              `probe ${String(n)}${warmup ? " (warm-up)" : ""}: ${record.verdict}${upperMs === null ? "" : ` ${upperMs.toFixed(1)} ms`}${retake ? `, taken again (${retake.join("; ")})` : ""}`,
            );
          },
        );
        probesStoppedAfter = ran.timedOutAt;
        for (const record of ran.judged)
          probes.push({
            verdict: record.verdict,
            upperMs: record.commit_to_stable_paint_ms,
          });
        if (ran.timedOutAt !== null) {
          const reason = `not run: probe ${String(ran.timedOutAt)} timed out and the load stopped`;
          const warmupsMissing = Math.max(
            0,
            run.plan.probeWarmups - ran.samples.length,
          );
          const missing = warmupsMissing + run.plan.probes - ran.judged.length;
          for (let index = 0; index < missing; index += 1) {
            const warmup = index < warmupsMissing;
            probeRecords.push({
              kind: "probe",
              k: ran.samples.length + index,
              warmup,
              verdict: "DNC",
              failure: reason,
              commit_to_stable_paint_ms: null,
            });
            if (!warmup) probes.push({ verdict: "DNC", upperMs: null });
          }
          log(reason);
        }
        if (run.plan.underLoad > 0 && ran.timedOutAt === null) {
          const grid = await lastGrid(session);
          const bursts =
            run.options.burst === undefined
              ? null
              : new Bursts(
                  run.options.burst,
                  "under load",
                  BURST_VISITS_UNDER_LOAD,
                  () => {
                    const bursting = calque("--burst");
                    if (bursting.pid === null)
                      throw new Error("--burst needs calque dev on this host");
                    return {
                      start: backgroundStart(run, bursting),
                      calquePid: bursting.pid,
                    };
                  },
                );
          try {
            underLoad.push(
              ...(await underLoadSamples(
                run,
                grid,
                loadStartedMs,
                run.plan.underLoad,
                bursts === null ? undefined : (n) => bursts.beforeVisit(n),
              )),
            );
          } catch (error) {
            sessionFailure = `a first visit under the load failed: ${error instanceof Error ? error.message : String(error)}`;
          }
          if (bursts !== null) burstOutcomes = await bursts.settled(run);
        }
      } catch (error) {
        if (!(error instanceof NetworkMemoryVoid))
          sessionFailure = `a probe failed: ${error instanceof Error ? error.message : String(error)}`;
      } finally {
        if (profiling) await stopProfile(run, session).catch(() => undefined);
        if (run.options.pageWrites !== undefined)
          await stopPageWrites(session.page).catch(() => undefined);
        if (engagementStart !== null)
          engagement = await readEngagement(
            session.page,
            engagementStart,
            session.network.monotonicMinusEpochSeconds,
          ).catch(() => null);
        load = await writer.stop();
        loadStoppedMs = hrtimeMs();
        if (run.tap !== null) walAtLoadStop = readWal(run);
        await prober.close();
        if (bootstraps !== null)
          writeRecord(run, "bootstrap-probe", {
            kind: "bootstrap-probe",
            narrow: run.options.bootstrapProbe,
            startedAt: bootstraps.startedAt,
            answers: await bootstraps.stop(),
          });
      }
      log(engagementLine(engagement));
      drain = await awaitQuietPublications(() =>
        readPublications(session.page),
      );
      if (run.options.pageWrites !== undefined) {
        pageWrites = await readPageWrites(
          session.page,
          session.network.monotonicMinusEpochSeconds,
        ).catch(() => null);
        log(pageWritesLine(pageWrites));
      }
      await monitor.stop();
      calqueCpu =
        server?.pid == null || cpuStart.seconds === null
          ? null
          : {
              seconds: (await processCpuSeconds(server.pid)) - cpuStart.seconds,
              wallMs: hrtimeMs() - cpuStart.ms,
            };
      if (run.candidate) {
        await run.candidate.sampler.settle();
        containerCpu = {
          wallMs: (loadStoppedMs ?? hrtimeMs()) - cpuStart.ms,
          containers: containerSpans(
            run.candidate.sampler,
            candidateContainers(run),
            cpuStart.ms,
            loadStoppedMs ?? hrtimeMs(),
          ),
        };
      }
      if (background !== null && voiding.reason === null) {
        try {
          backgroundReport = await background.stop();
          backgroundFailure = backgroundProblem(
            run.options.backgroundClients ?? 0,
            backgroundReport,
          );
          log(backgroundReportLine(backgroundReport));
          if (backgroundFailure !== null) log(backgroundFailure);
        } catch (error) {
          if (!(error instanceof NetworkMemoryVoid)) throw error;
          voided(error.reason);
        }
      }
      log(
        `load: ${String(load.completed)} transactions at ${load.transactionsPerSecond?.toFixed(1) ?? "?"} per second; the page ${drain.quiet ? `stopped publishing ${drain.lastChangeMs.toFixed(0)} ms after the load` : `kept publishing for ${String(DRAIN_TIMEOUT_MS)} ms after the load`}`,
      );
      if (!drain.quiet)
        finalFailure = `the page kept publishing for ${String(DRAIN_TIMEOUT_MS)} ms after the load stopped`;
      try {
        shaping =
          shapingFloorMs(run.options.network) === null
            ? judgeShaping(run.options.network, [])
            : await shapingWitness(run, session);
        log(shapingLine(shaping));
        if (shaping.shaped === false) shapingFailure = unshapedFailure(shaping);
      } catch (error) {
        shapingFailure = `the shaping witness failed: ${error instanceof Error ? error.message : String(error)}`;
      }
      if (shapingFailure !== null) log(shapingFailure);
    }
    if (sessionFailure !== null) finalFailure = sessionFailure;
    await session.capture.stop();
    await session.rss.stop();
    facts = await readPageFacts(session.page);
    if (finalFailure === null) {
      const state = readSourceState(run.tables, run.sourceEnvironment);
      finalOracle = await pageOracle(
        oraclePage(session.page, run.options.oracle),
        run.tables,
        state.reference,
      );
      if (finalOracle.unsettled !== null)
        finalFailure = `the final oracle: ${finalOracle.unsettled}`;
      else {
        finalProblems.push(...finalOracle.problems);
        if (facts.gridRows !== state.events)
          finalProblems.push(
            `the grid shows ${String(facts.gridRows)} events and PostgreSQL holds ${String(state.events)}`,
          );
        if (chartText(facts.chart) !== chartText(state.buckets))
          finalProblems.push(
            "the chart differs from GROUP BY status, priority",
          );
      }
    }
    if (run.options.pageWrites !== undefined)
      finalProblems.push(
        ...(pageWrites === null
          ? ["the page's writes were not read"]
          : pageWriteProblems(pageWrites)),
      );
    const rss = session.rss.summary();
    const longTasks = longTaskSummary(facts);
    return {
      probes:
        sessionFailure === null && voiding.reason === null
          ? probes
          : Array.from({ length: run.plan.probes }, () => ({
              verdict: "DNC" as const,
              upperMs: null,
            })),
      retaken,
      artifactRetryMarks: artifactRetryMarks(facts.marks),
      peakRssBytes: rss.browserPeakBytes,
      longestTaskMs: longTasks.longestMs,
      rowChangesPerSecond: load?.rowChangesPerSecond ?? null,
      finalOracle,
      finalProblems,
      finalFailure,
      shaping,
      shapingFailure,
      engagement,
      voidReason: voiding.reason,
      underLoad,
      containerCpu,
    };
  } finally {
    // Written on every path: a failed session's load, probes and series
    // explain why it failed.
    background?.kill();
    await monitor?.stop().catch(() => undefined);
    await monitorPsql?.close();
    const after = readEnvironment(run.postgres);
    run.readings.push(before, after);
    writeRecord(run, "realtime-0", {
      kind: "realtime",
      startedAtMs,
      browserLaunches: session.browserLaunches,
      artifactRetryMarks:
        facts === null ? null : artifactRetryMarks(facts.marks),
      sessionFailure,
      probesStoppedAfter,
      retaken,
      clock,
      wallDriftAtLoadMs,
      shaping,
      shapingFailure,
      engagement,
      ...(run.options.pageWrites === undefined
        ? {}
        : {
            pageWrites: { everyMs: run.options.pageWrites, writes: pageWrites },
          }),
      load,
      loadStoppedMs,
      loadSchedule: {
        transactionsPerSecond: loadTransactionsPerSecond(run.options),
        rowChangesPerTransaction: LOAD_ROW_CHANGES_PER_TRANSACTION,
        sessions: LOAD_SESSIONS,
        maxOutstanding: LOAD_OUTSTANDING,
      },
      drain,
      ...(run.options.backgroundClients === undefined
        ? {}
        : {
            background: {
              clients: run.options.backgroundClients,
              placement: background?.placement ?? null,
              ready: background?.ready ?? null,
              report: backgroundReport,
              failure: backgroundFailure,
              void: voiding.reason,
            },
          }),
      ...(run.options.burst === undefined ? {} : { bursts: burstOutcomes }),
      ...(run.tap === null
        ? {}
        : { wal: { atLoadStart: walAtLoadStart, atLoadStop: walAtLoadStop } }),
      calqueCpu,
      containerCpu,
      memory: session.rss.summary(),
      longTasks: facts === null ? null : longTaskSummary(facts),
      finalOracle,
      finalProblems,
      finalFailure,
      pageErrors: session.pageErrors,
      series: monitor?.samples ?? [],
      environment: { before, after },
    });
    for (const [index, record] of probeRecords.entries())
      writeRecord(run, `probe-${String(index)}`, record);
    await closeSession(session);
  }
}

/** Background clients whose transactions the observers decode. */
const BACKGROUND_OBSERVERS = 8;

function connectionOf(run: Run): NonNullable<Run["connection"]> {
  if (!run.connection)
    throw new Error("the bootstrap probe needs the run's connection");
  return run.connection;
}

/**
 * What a background client bootstraps with: the page's own request
 * (`requestPlan`), posted to calque's loopback address.
 */
/** The start a bootstrap outside the browser asks calque for a plan with. */
export function backgroundStart(
  run: Run,
  server: CalqueServer,
): BootstrapStart {
  if (!run.connection)
    throw new Error("background clients need the run's connection");
  return {
    ...run.connection,
    ...bootstrapElement(readFileSync(join(PAGE_ROOT, "index.html"), "utf8")),
    endpoint: `${server.endpoint}/`,
  };
}

function backgroundReadyLine(ready: BackgroundClients["ready"]): string {
  const failures = Object.entries(ready.bootstrapFailures)
    .map(([status, count]) => `${status} x${String(count)}`)
    .join(", ");
  const each = ready.bootstrapLatencyMs;
  return `background clients: ${String(ready.bootstrapped)} bootstrapped in ${(ready.bootstrapMs / 1_000).toFixed(1)} s${each === null ? "" : `, each p50 ${each.p50.toFixed(0)} ms, p95 ${each.p95.toFixed(0)} ms, max ${each.max.toFixed(0)} ms`}${failures === "" ? "" : `; refused: ${failures}`}`;
}

function backgroundReportLine(report: BackgroundReport): string {
  const ms = (value: number | null) =>
    value === null ? "-" : `${value.toFixed(0)} ms`;
  const latency = report.observers.commitToArrivalMs;
  return `background clients: ${String(report.requests)} requests, ${String(report.batches)} batches, ${report.settled ? `settled in ${ms(report.settleMs)}` : `${String(report.distinctFinalCursors)} cursors after ${ms(report.settleMs)}`}; observers saw ${String(report.observers.transactions)} transactions, commit to arrival p50 ${ms(latency.p50)}, p95 ${ms(latency.p95)}, max ${ms(latency.max)}; spread p50 ${ms(report.observers.spreadMs.p50)}, p95 ${ms(report.observers.spreadMs.p95)}; the clients' process took ${report.loadClient.cpuSeconds.toFixed(1)} s of CPU in ${report.loadClient.wallSeconds.toFixed(1)} s, event-loop delay p99 ${ms(report.loadClient.eventLoopDelayMs.p99)}`;
}

/** Why the background clients do not count as following the stream, or null. */
export function backgroundProblem(
  clients: number,
  report: BackgroundReport,
): string | null {
  if (report.bootstrapped !== clients)
    return `${String(clients - report.bootstrapped)} of ${String(clients)} background clients got no plan`;
  if (report.allLiveMs === null)
    return "not every background client received a batch";
  if (!report.settled)
    return `the background clients ended on ${String(report.distinctFinalCursors)} cursors`;
  return null;
}

interface PublicationDrain {
  readonly quiet: boolean;
  /** From the load's stop to the last change in the page's count. */
  readonly lastChangeMs: number;
  readonly publicationsAtLoadStop: number | null;
  readonly publicationsAtEnd: number | null;
}

/**
 * Wait up to `timeoutMs` for the page's publication count to hold still for
 * `quietMs`, starting when the load stopped. A page still publishing at the
 * end is reported, not thrown, so the session's record keeps it.
 */
export async function awaitQuietPublications(
  read: () => Promise<number | null>,
  quietMs: number = PUBLICATION_QUIET_MS,
  timeoutMs: number = DRAIN_TIMEOUT_MS,
): Promise<PublicationDrain> {
  const started = hrtimeMs();
  const atLoadStop = await read();
  let last = atLoadStop;
  let changedAt = started;
  while (hrtimeMs() - started < timeoutMs) {
    await delay(Math.min(100, quietMs));
    const count = await read();
    if (count !== last) {
      last = count;
      changedAt = hrtimeMs();
    } else if (hrtimeMs() - changedAt >= quietMs)
      return {
        quiet: true,
        lastChangeMs: changedAt - started,
        publicationsAtLoadStop: atLoadStop,
        publicationsAtEnd: count,
      };
  }
  return {
    quiet: false,
    lastChangeMs: changedAt - started,
    publicationsAtLoadStop: atLoadStop,
    publicationsAtEnd: last,
  };
}

/** The grid's hash in the page's latest frame, once its capture caught up. */
async function lastGrid(session: Session): Promise<string> {
  const capture = session.capture;
  const drainDeadline = hrtimeMs() + 5_000;
  while (!capture.complete && hrtimeMs() < drainDeadline) await delay(10);
  const grid = capture.prefix().at(-1)?.grid;
  if (!grid) throw new Error("no grid hash after the probes");
  return grid;
}

async function probe(
  run: Run,
  session: Session,
  prober: PsqlSession,
  k: number,
  clockPassed: boolean,
  wallDriftAtLoadMs: number,
) {
  const capture = session.capture;
  const startDelayMs = randomInt(PROBE_START_SPREAD_MS);
  await delay(startDelayMs);
  const drainDeadline = hrtimeMs() + 5_000;
  while (!capture.complete && hrtimeMs() < drainDeadline) await delay(10);
  const frames = capture.prefix();
  const beforeHash = frames.at(-1)?.grid ?? referenceOf(run).grid;
  if (!beforeHash) throw new Error("no grid hash before the probe");
  const signalsBefore = capture.signals.length;
  const errorsBefore = session.pageErrors.length;
  const wallShiftMs = (await readWallDriftMs(session.page)) - wallDriftAtLoadMs;
  session.network.wallShiftMs = wallShiftMs;
  const drift = new DriftAtChanges(() => readWallDriftMs(session.page), frames);
  let xid: number | null = null;
  await prober.run(
    `BEGIN;\n${probeInsertSql(run.options.dataset, k)}`,
    `bench-probe-${String(k)}-begin`,
  );
  if (run.tap !== null) {
    const [hex] = await prober.query(
      probeMarkerSql(k),
      `bench-probe-${String(k)}-marker`,
    );
    if (!hex?.trim())
      throw new Error(`probe ${String(k)}'s row has no message to mark`);
    await run.tap.watch(k, Buffer.from(hex.trim(), "hex"));
    const [id] = await prober.query(
      "SELECT pg_current_xact_id()::text::bigint % 4294967296;\n",
      `bench-probe-${String(k)}-xid`,
    );
    xid = Number(id?.trim());
  }
  const tBefore = hrtimeMs();
  await prober.run("COMMIT;\n", `bench-probe-${String(k)}-commit`);
  const tAfter = hrtimeMs();
  const quietMs = STABLE_PAINT_RULE.holdWindowMilliseconds + HOLD_MARGIN_MS;
  let reference: string | null = null;
  let publishedMs: number | null = null;
  for (;;) {
    await delay(25);
    await drift.observe(capture.prefix());
    if (run.tap !== null && publishedMs === null)
      publishedMs = await firstPublicationOf(session, "events", tBefore);
    const now = hrtimeMs();
    const state = settle(
      capture.prefix(),
      "grid",
      beforeHash,
      tBefore,
      now,
      quietMs,
    );
    if (state.settled && capture.complete) {
      reference = state.reference;
      break;
    }
    if (now - tBefore > PROBE_TIMEOUT_MS) break;
  }
  const window = capture
    .prefix()
    .filter((frame) => frame.timestampMs >= tBefore);
  const signals = capture.signals
    .slice(signalsBefore)
    .map((entry) => entry.signal);
  const judgement =
    reference === null
      ? null
      : judgeStablePaint(window, "grid", reference, {
          fromMs: tBefore,
          signals,
        });
  const match = window.find(
    (frame) => frame.timestampMs === judgement?.matchMs,
  );
  const wallDriftMs =
    ((match && drift.after(match.receivedMs)) ??
      (await readWallDriftMs(session.page))) -
    wallDriftAtLoadMs -
    wallShiftMs;
  const gridRows = await readGridRows(session.page);
  const error = reportedError(
    await readPageState(session.page),
    session.pageErrors.slice(errorsBefore),
  );
  const publications = await publicationsBetween(
    session,
    tBefore,
    judgement?.matchMs ?? hrtimeMs(),
  );
  const expectedRows = BENCH_ROW_COUNTS.events + 1 + k + 1;
  const frameClock = frameClockCheck(window);
  const hostSleptMs = rereadHostSleep();
  const invalid = probeInvalidity(judgement, {
    sessionClockPassed: clockPassed,
    frameClockPassed: frameClock.passed,
    wallDriftMs,
    hostSleptMs,
  });
  const verdict: Verdict =
    reference === null || error !== null
      ? "DNC"
      : gridRows !== expectedRows
        ? "INCORRECT"
        : invalid.length > 0
          ? "INVALID_RUN"
          : judgement?.matchMs == null
            ? "DNC"
            : "PASS";
  const upperMs =
    judgement?.matchMs == null ? null : judgement.matchMs - tBefore;
  return {
    kind: "probe",
    k,
    verdict,
    timedOut: reference === null,
    failure:
      error ??
      (reference === null
        ? `the grid did not settle within ${String(PROBE_TIMEOUT_MS)} ms of t_before`
        : null),
    invalid,
    commit_to_stable_paint_ms: upperMs,
    // What the list of probes taken again reports; see `reachedMs`.
    reached_ms: reachedMs(judgement, window, "grid", reference, tBefore),
    lower_bound_ms:
      judgement?.matchMs == null ? null : judgement.matchMs - tAfter,
    startDelayMs,
    tBeforeMs: tBefore,
    tAfterMs: tAfter,
    wallShiftMs,
    wallDriftMs,
    hostSleptMs,
    frameClock,
    beforeHash,
    reference,
    gridRows,
    expectedGridRows: expectedRows,
    judgement: judgementRecord(judgement),
    publications,
    split:
      run.tap === null ? null : { leftMs: run.tap.seen(k), publishedMs, xid },
    frames: framesRecord(window),
  };
}

/** Probe k's message as stored, in hex: what the tap looks for. */
function probeMarkerSql(k: number): string {
  return `SELECT encode(convert_to(message, 'UTF8'), 'hex') FROM incidents.events WHERE bench_index = ${String(probeBenchIndex(k))};\n`;
}

/** The page's first publication at or after `fromMs` that moved `collection`, on the frame clock. */
async function firstPublicationOf(
  session: Session,
  collection: string,
  fromMs: number,
): Promise<number | null> {
  const offset = session.network.monotonicMinusEpochSeconds;
  if (offset === null) return null;
  const read = await session.page.evaluate(
    (name) => ({
      timeOrigin: performance.timeOrigin,
      at:
        (globalThis as unknown as BenchWindow).__incidents?.publicationLog
          ?.filter((publication) =>
            publication.changedCollections.includes(name),
          )
          .map((publication) => publication.at) ?? [],
    }),
    collection,
  );
  return (
    read.at
      .map((at) =>
        mapEpochSecondsToMonotonicMilliseconds(
          (read.timeOrigin + at) / 1_000,
          offset,
        ),
      )
      .find((atMs) => atMs >= fromMs) ?? null
  );
}

interface WalReading {
  readonly atMs: number;
  readonly walRecords: number;
  readonly walBytes: number;
  readonly writes: number;
  readonly fsyncs: number;
  readonly writeMs: number;
  readonly fsyncMs: number;
  readonly postgresCpuSeconds: number | null;
}

/** The source cluster's WAL counters: pg_stat_wal's and the wal rows of pg_stat_io. */
function readWal(run: Run): WalReading {
  const atMs = hrtimeMs();
  const [walRecords, walBytes, writes, fsyncs, writeMs, fsyncMs] = runSql(
    "SELECT w.wal_records, w.wal_bytes, io.writes, io.fsyncs, io.write_time, io.fsync_time FROM pg_stat_wal w, (SELECT coalesce(sum(writes), 0) AS writes, coalesce(sum(fsyncs), 0) AS fsyncs, coalesce(sum(write_time), 0) AS write_time, coalesce(sum(fsync_time), 0) AS fsync_time FROM pg_stat_io WHERE object = 'wal') io;\n",
    run.adminEnvironment,
  )
    .trim()
    .split("\t")
    .map(Number);
  return {
    atMs,
    walRecords: walRecords ?? Number.NaN,
    walBytes: walBytes ?? Number.NaN,
    writes: writes ?? Number.NaN,
    fsyncs: fsyncs ?? Number.NaN,
    writeMs: writeMs ?? Number.NaN,
    fsyncMs: fsyncMs ?? Number.NaN,
    postgresCpuSeconds: run.postgres.cpuSeconds(null),
  };
}

/**
 * The publications the page's main thread was told of from `fromMs` to `toMs`
 * on the frame clock, each with the newest source commit it carried, or null
 * when the page keeps no log. A publication splits a probe's time at the page:
 * calque, the transport and the worker before it, the page's paint and the
 * screencast after.
 */
export async function publicationsBetween(
  session: Session,
  fromMs: number,
  toMs: number,
): Promise<
  | {
      readonly atMs: number;
      readonly commitTimeUnixMicros: string | null;
      readonly changedCollections: readonly string[];
    }[]
  | null
> {
  const offset = session.network.monotonicMinusEpochSeconds;
  const read = await session.page.evaluate(() => ({
    timeOrigin: performance.timeOrigin,
    log:
      (globalThis as unknown as BenchWindow).__incidents?.publicationLog ??
      null,
  }));
  if (offset === null || read.log === null) return null;
  return read.log.flatMap((publication) => {
    const atMs = mapEpochSecondsToMonotonicMilliseconds(
      (read.timeOrigin + publication.at) / 1_000,
      offset,
    );
    return atMs >= fromMs && atMs <= toMs
      ? [
          {
            atMs,
            commitTimeUnixMicros: publication.commitTimeUnixMicros,
            changedCollections: publication.changedCollections,
          },
        ]
      : [];
  });
}
