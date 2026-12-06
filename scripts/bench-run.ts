/** A run's phases in order: seed, prepare, hold, tail, reference pass, cold samples, realtime session, and the summary they feed. */
import { cpSync, mkdirSync } from "node:fs";
import { dirname, join, relative } from "node:path";
import { brotliSummary, plannedArtifact } from "./bench-brotli.ts";
import { BURST_VISITS_COLD, Bursts } from "./bench-burst.ts";
import {
  type CalqueServer,
  destroyState,
  holdFailure,
  holdText,
  holdUntilLogged,
  readClientEnv,
  startCalque,
  waitForReady,
} from "./bench-calque.ts";
import { isCalqueCandidate, type ServiceCandidate } from "./bench-candidate.ts";
import {
  type ColdResult,
  coldSample,
  referencePass,
  settleCold,
  withRetryMarks,
} from "./bench-cold.ts";
import { devArguments, unjudgedReasons } from "./bench-conditions.ts";
import {
  createContentGenerator,
  defaultContentFixtureSeams,
  seedContentFixture,
} from "./bench-content-fixture.ts";
import {
  expectedObject,
  referenceOf,
  type Run,
  type RunCandidate,
  servedBrotli,
} from "./bench-context.ts";
import {
  evaluateValidationReport,
  FIXTURE_DATABASE_ENV,
} from "./bench-fixture.ts";
import { emptyPagePeaks } from "./bench-baseline.ts";
import { hrtimeMs, readEnvironment } from "./bench-host.ts";
import { judgePreflight, kernelLine, preflightLine } from "./bench-netshape.ts";
import {
  BENCH_TABLES,
  benchCountProblems,
  benchLoadDdl,
  benchSeedSql,
  benchValidationSql,
  DATASETS,
  GROUP_VIEW,
  QUERY_VIEW,
  readQueryExpectation,
  readSourceState,
  SEED_ORDER,
  tableCountsSql,
} from "./bench-oracle.ts";
import { requestPlan } from "./bench-page-server.ts";
import { runSql } from "./bench-postgres.ts";
import {
  type CompleteSet,
  prepareService,
  preparationSummary,
  firstIsFinal,
  readCalqueRows,
  readCalqueSet,
  unreadySet,
} from "./bench-preparation.ts";
import {
  backgroundStart,
  realtimePasses,
  realtimeSession,
} from "./bench-realtime.ts";
import { underLoadSummary } from "./bench-under-load.ts";
import { log, redactedUrl, writeRecord } from "./bench-record.ts";
import {
  aboveWireMs,
  artifactObjectLine,
  artifactObjectReasons,
  directionalReasons,
  distribution,
  edgeProtocolLine,
  judgeArtifactObject,
  judgeEdgeProtocol,
  judgePageCoding,
  pageCodingLine,
  rankedValue,
  runPasses,
  thresholdRows,
  wireByPurpose,
} from "./bench-results.ts";
import { RETAKES, type Retaken, takeSamples } from "./bench-samples.ts";
import {
  prepareSchemaRun,
  schemaDevArguments,
  schemaSample,
  type SchemaResult,
  settleSchema,
  schemaSummary,
} from "./bench-schema.ts";
import { storedRowsSummary } from "./bench-stored-rows.ts";
import {
  readRecut,
  type RecutRecord,
  RecutSampler,
  recutWindows,
  settleRecuts,
  type TailRecord,
  writeTail,
} from "./bench-tail.ts";
import { delay } from "./demo-process.ts";
import { parsePrivateClientEnvironment, stopChild } from "./demo.ts";

const AUTOVACUUM_TIMEOUT_MS = 600_000;

/** `measure`, then the run's `calque dev` stopped and its state destroyed. */
export async function runBench(run: Run) {
  try {
    return await measure(run);
  } finally {
    if (run.server) {
      await stopChild(run.server.handle);
      run.servers.delete(run.server.handle);
    }
    run.server = null;
    try {
      const service = serviceOf(run);
      if (service !== null) await service.candidate.destroy(service.run);
      else
        destroyState(
          run.calque,
          run.stateDirectory,
          run.serviceEnvironment,
          run.calqueContainer,
        );
    } catch (error) {
      log(error instanceof Error ? error.message : String(error));
    }
  }
}

/** The run's candidate where it is another sync server, or null. */
function serviceOf(
  run: Run,
): (RunCandidate & { readonly candidate: ServiceCandidate }) | null {
  const candidate = run.candidate;
  return candidate !== null && !isCalqueCandidate(candidate.candidate)
    ? { ...candidate, candidate: candidate.candidate }
    : null;
}

type Hold = Awaited<ReturnType<typeof holdUntilLogged>>;

/** What one preparation of the run's calque on empty storage left. */
interface CalquePreparation {
  readonly server: CalqueServer;
  /** Readiness, or null where calque never became ready. */
  readonly ms: number | null;
  readonly set: CompleteSet | null;
  readonly hold: Hold | null;
  /** The complete set, or readiness without a candidate; null where neither came. */
  readonly done: number | null;
}

/**
 * Starts the run's calque on empty storage, waits until it is ready, and
 * writes the record `name` and its log line. A candidate's preparation holds
 * and reads its complete set, as each other candidate's reader does.
 */
async function prepareCalque(
  run: Run,
  name: string,
  label: string,
  n: number,
  counted: ReadonlyMap<string, number>,
  holdFor: string,
): Promise<CalquePreparation> {
  const logPath = join(run.directory, "logs", `${name}.log`);
  destroyState(
    run.calque,
    run.stateDirectory,
    run.serviceEnvironment,
    run.calqueContainer,
  );
  mkdirSync(dirname(run.stateDirectory), { recursive: true });
  const startedAtMs = Date.now();
  const before = readEnvironment(run.postgres);
  const started = hrtimeMs();
  const server = startCalque(
    run.calque,
    run.stateDirectory,
    run.calquePort,
    run.calqueMetricsPort,
    run.pageOrigin,
    run.calquePublicBaseUrl,
    run.serviceEnvironment,
    logPath,
    [...devArguments(run.options), ...schemaDevArguments(run)],
    run.calqueContainer,
  );
  run.server = server;
  run.servers.add(server.handle);
  const ready = await waitForReady(server, started);
  const ms = "ms" in ready ? ready.ms : null;
  let hold: Hold | null = null;
  let set: CompleteSet | null = null;
  let first: Awaited<ReturnType<typeof readCalqueRows>> | null = null;
  // A first read that found the final artifacts read no earlier one.
  let final = false;
  if (run.candidate !== null) {
    if (ms === null)
      set = await unreadySet(
        run,
        run.candidate,
        started,
        "failure" in ready ? ready.failure : "not ready",
      );
    else {
      first =
        run.options.firstSet === true
          ? await readCalqueRows(run, server, counted, started)
          : null;
      hold = await holdUntilLogged(server.log, server.handle.exited, holdFor);
      const failure = holdFailure(run.options, hold);
      set =
        failure === null
          ? await readCalqueSet(
              run,
              run.candidate,
              server,
              counted,
              started,
              ms,
            )
          : await unreadySet(run, run.candidate, started, failure);
      final =
        first !== null &&
        firstIsFinal(first.representations, set.representations);
      set = {
        ...set,
        readyMs: ms,
        ...(first === null
          ? {}
          : { firstSetMs: final ? set.completeSetMs : first.completeSetMs }),
      };
    }
  }
  const after = readEnvironment(run.postgres);
  run.readings.push(before, after);
  const done = set === null ? ms : set.completeSetMs;
  writeRecord(run, name, {
    kind: "prepare",
    n,
    startedAtMs,
    verdict: done === null ? "DNC" : "PASS",
    failure: set?.failure ?? ("failure" in ready ? ready.failure : null),
    server_preparation_ms: ms,
    ...(set === null
      ? {}
      : {
          arm: run.candidate?.candidate.arm ?? null,
          ready_ms: set.readyMs,
          complete_set_ms: set.completeSetMs,
          ...(first === null
            ? {}
            : final
              ? { first_is_final: true }
              : {
                  first_complete_set_ms: first.completeSetMs,
                  first_rows: first.rows,
                  first_failure: first.failure,
                }),
          rows: set.rows,
          hold,
          containers: set.containers,
          images: set.images,
          storage: set.storage,
        }),
    log: relative(run.directory, logPath),
    environment: { before, after },
  });
  log(
    `${label}: ${done === null ? `DNC (${set?.failure ?? ("failure" in ready ? ready.failure : "")})` : `${(ms ?? 0).toFixed(0)} ms${first === null ? "" : final ? ", the first read found the final artifacts" : `, first complete set ${first.completeSetMs === null ? `failed (${first.failure ?? ""})` : `in ${first.completeSetMs.toFixed(0)} ms`}`}${set === null ? "" : `, complete set in ${done.toFixed(0)} ms`}`}`,
  );
  return { server, ms, set, hold, done };
}

async function stopServer(run: Run, server: CalqueServer): Promise<void> {
  await stopChild(server.handle);
  run.servers.delete(server.handle);
  run.server = null;
}

/** Holds until `server` logs `holdFor`, and throws where the run cannot go on. */
async function holdServer(
  run: Run,
  server: CalqueServer,
  holdFor: string,
): Promise<Hold> {
  log(`holding until calque logs "${holdFor}"`);
  const hold = await holdUntilLogged(server.log, server.handle.exited, holdFor);
  log(
    `held ${hold.heldMs.toFixed(0)} ms: ${hold.logged ? "logged" : "not logged"}`,
  );
  const failure = holdFailure(run.options, hold);
  if (failure !== null) throw new Error(failure);
  return hold;
}

/** Points the run's pages at `server` and reads what it plans for them. */
async function connect(run: Run, server: CalqueServer): Promise<void> {
  const settings = parsePrivateClientEnvironment(
    readClientEnv(server, run.stateDirectory),
  );
  if (settings.endpoint !== server.endpoint)
    throw new Error(
      "client.env names another endpoint than the running calque dev",
    );
  run.connection = {
    // client.env names calque's loopback address; the page reaches it
    // through the edge when there is one.
    endpoint: `${server.publicEndpoint}/`,
    bearerToken: settings.bearerToken,
  };
  // Outside the `try`: an answer that is no plan ends the run.
  const plan = await requestPlan(run.connection, `${server.endpoint}/`);
  try {
    run.calqueArtifact = plannedArtifact(plan);
    log(
      `calque plans its ${run.calqueArtifact.encoding} object of ${String(run.calqueArtifact.encodedBytes)} bytes`,
    );
  } catch (error) {
    log(
      `the run's own plan names no single compressed artifact: ${String(error)}`,
    );
  }
}

/**
 * `--early-visits`: each a preparation of the run's calque on empty storage,
 * held as the run's own preparations are, then at once one cold visit,
 * `early-<n>`, while any encode calque starts after the hold still runs. The
 * last one's calque serves the rest of the run.
 */
async function earlyVisits(
  run: Run,
  counted: ReadonlyMap<string, number>,
  holdFor: string,
): Promise<ColdResult[]> {
  const visits: ColdResult[] = [];
  for (let n = 0; n < (run.options.earlyVisits ?? 0); n += 1) {
    if (run.server) await stopServer(run, run.server);
    const prepared = await prepareCalque(
      run,
      `prepare-early-${String(n)}`,
      `early preparation ${String(n)}`,
      n,
      counted,
      holdFor,
    );
    if (prepared.done === null)
      throw new Error(`early preparation ${String(n)} did not complete`);
    if (prepared.hold === null) await holdServer(run, prepared.server, holdFor);
    await connect(run, prepared.server);
    const sample = await coldSample(run, "early", n);
    settleCold(run, sample, null);
    visits.push(sample);
  }
  return visits;
}

/**
 * The 100k rows from `--dataset`, the sentinels and the load table, refused
 * unless v1's checks at the cut (`benchValidationChecks`) pass. A content-v1
 * cut is seeded by the variant's own seed, which asks the variant's checks
 * too.
 */
export async function seedSource(
  run: Pick<Run, "options" | "sourceEnvironment" | "serviceEnvironment">,
): Promise<void> {
  if (run.options.dataset === "v1") {
    runSql(benchSeedSql(), run.sourceEnvironment);
    const validated = evaluateValidationReport(
      runSql(benchValidationSql(), run.sourceEnvironment),
    );
    if (!validated.valid)
      throw new Error(
        `the v1 cut failed v1's checks: ${validated.failedChecks.join(", ")}`,
      );
    return;
  }
  await seedContentFixture(
    {
      ...run.sourceEnvironment,
      [FIXTURE_DATABASE_ENV]: run.serviceEnvironment.CALQUE_DATABASE_URL,
    },
    defaultContentFixtureSeams,
    BENCH_TABLES,
    createContentGenerator(),
    benchValidationSql(),
  );
  runSql(benchLoadDdl, run.sourceEnvironment);
}

async function measure(run: Run) {
  log(`seeding ${DATASETS[run.options.dataset]}`);
  const seedStarted = hrtimeMs();
  await seedSource(run);
  const seedMs = hrtimeMs() - seedStarted;
  const counted = new Map(
    runSql(tableCountsSql, run.sourceEnvironment)
      .split("\n")
      .filter((line) => line.length > 0)
      .map((line) => {
        const [table = "", count = ""] = line.split("\t");
        return [table, Number(count)] as const;
      }),
  );
  const countProblems = benchCountProblems(counted);
  if (countProblems.length > 0)
    throw new Error(`the seed is wrong: ${countProblems.join("; ")}`);
  // The vacuum and the autovacuum wait keep preparation times comparable
  // across runs.
  runSql(
    `VACUUM (ANALYZE) ${[...SEED_ORDER, "bench_load"].map((table) => `incidents.${table}`).join(", ")};\n`,
    run.sourceEnvironment,
  );
  const vacuumStarted = hrtimeMs();
  for (;;) {
    const workers = Number(
      runSql(
        "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'autovacuum worker';\n",
        run.adminEnvironment,
      ).trim(),
    );
    if (workers === 0) break;
    if (hrtimeMs() - vacuumStarted > AUTOVACUUM_TIMEOUT_MS)
      throw new Error("an autovacuum worker was still running after 600 s");
    await delay(500);
  }
  const autovacuumWaitMs = hrtimeMs() - vacuumStarted;
  prepareSchemaRun(run);

  const preparations: (number | null)[] = [];
  // M1 for a candidate: each preparation's readiness and complete set.
  const completeSets: CompleteSet[] = [];
  const service = serviceOf(run);
  if (service !== null && run.options.earlyVisits !== undefined)
    throw new Error(
      "--early-visits prepares calque again for each visit, so it takes no other sync server's candidate",
    );
  let hold: Hold | null = null;
  const holdFor = holdText(run.options);
  for (let n = 0; n < run.plan.preparations; n += 1) {
    const last = n === run.plan.preparations - 1;
    if (service !== null) {
      const logPath = join(run.directory, "logs", `prepare-${String(n)}.log`);
      const startedAtMs = Date.now();
      const before = readEnvironment(run.postgres);
      const set = await prepareService(run, service, counted, n);
      const after = readEnvironment(run.postgres);
      run.readings.push(before, after);
      preparations.push(set.readyMs);
      completeSets.push(set);
      writeRecord(run, `prepare-${String(n)}`, {
        kind: "prepare",
        n,
        startedAtMs,
        arm: service.candidate.arm,
        verdict: set.completeSetMs === null ? "DNC" : "PASS",
        failure: set.failure,
        server_preparation_ms: set.readyMs,
        ready_ms: set.readyMs,
        complete_set_ms: set.completeSetMs,
        rows: set.rows,
        containers: set.containers,
        images: set.images,
        storage: set.storage,
        log: relative(run.directory, logPath),
        environment: { before, after },
      });
      log(
        `preparation ${String(n)}: ${set.completeSetMs === null ? `DNC (${set.failure ?? ""})` : `ready in ${set.readyMs?.toFixed(0) ?? "?"} ms, complete set in ${set.completeSetMs.toFixed(0)} ms`}`,
      );
      if (!last || set.completeSetMs === null)
        await service.candidate.stop(service.run);
      if (last && set.completeSetMs === null)
        throw new Error("the last preparation did not complete");
      continue;
    }
    const prepared = await prepareCalque(
      run,
      `prepare-${String(n)}`,
      `preparation ${String(n)}`,
      n,
      counted,
      holdFor,
    );
    if (prepared.hold !== null) hold = prepared.hold;
    if (prepared.set !== null) completeSets.push(prepared.set);
    preparations.push(prepared.ms);
    const done = prepared.done;
    if (!last || done === null) await stopServer(run, prepared.server);
    if (last && done === null)
      throw new Error("the last preparation did not complete");
  }
  if (service === null && !run.server)
    throw new Error("the last preparation did not complete");
  let tail: TailRecord | null = null;
  if (run.server !== null) {
    const server = run.server;
    hold ??= await holdServer(run, server, holdFor);
    // The artifacts every cold sample fetches, before teardown destroys them.
    if (run.options.diagnostic && server.container === null)
      cpSync(
        join(run.stateDirectory, "objects"),
        join(run.directory, "objects"),
        { recursive: true },
      );
    await connect(run, server);
  }

  let recut: RecutRecord | null = null;
  if (run.options.tail !== undefined) {
    if (!run.server || !run.connection)
      throw new Error("--tail needs the serving calque");
    const recutsBefore = (await readRecut(run.server.metricsEndpoint)).recuts;
    const sampler = new RecutSampler(run.server, run.stateDirectory);
    sampler.start();
    try {
      tail = await writeTail(run.server.metricsEndpoint, run, run.options.tail);
      const settled = await settleRecuts(run.server, recutsBefore);
      await sampler.stop();
      recut = { ...settled, windows: recutWindows(sampler.samples) };
    } finally {
      await sampler.stop();
    }
    log(
      `re-cut ${String(recut.recuts)} times; ${String(recut.tailEntries)} entries past the newest cut ${(recut.settleMs / 1000).toFixed(0)} s after the tail`,
    );
    if (sampler.errors.length > 0)
      log(`re-cut sampler: ${String(sampler.errors.length)} failed samples`);
    // Every page after this plans the newest cut, so the run judges its object.
    if (recut.recuts > 0) {
      const replanned = await requestPlan(
        run.connection,
        `${run.server.endpoint}/`,
      );
      run.calqueArtifact = plannedArtifact(replanned);
      log(
        `calque now plans its ${run.calqueArtifact.encoding} object of ${String(run.calqueArtifact.encodedBytes)} bytes`,
      );
    }
  }

  log("reading PostgreSQL");
  run.source = readSourceState(run.tables, run.sourceEnvironment);
  run.queryExpectation = readQueryExpectation(run.sourceEnvironment);
  if (run.shaper) {
    const ports = [...run.shapedPorts];
    log(`shaping loopback ports ${ports.join(", ")} in the kernel`);
    run.shaper.engage(ports);
    const before = run.shaper.checks.before;
    if (before) log(kernelLine("before the first sample", before));
  }
  log("reference pass");
  await referencePass(run);
  const early = await earlyVisits(run, counted, holdFor);

  const warmups: ColdResult[] = [];
  const traced: ColdResult[] = [];
  const schema: SchemaResult[] = [];
  let schemaRetaken: Retaken[] = [];
  let taken: Awaited<ReturnType<typeof takeSamples<ColdResult>>> = {
    samples: [],
    judged: [],
    retaken: [],
    timedOutAt: null,
  };
  let movedTables: string[] = [];
  if (run.options.schemaChange !== undefined) {
    // Every sample is a schema sample. A judged one that is INVALID_RUN for
    // the instrument alone is taken again, as a cold sample is; every other
    // sample counts as it ran.
    const server = run.server;
    if (!server) throw new Error("--schema-change needs the serving calque");
    const take = async (kind: SchemaResult["kind"], n: number) => {
      const sample = await schemaSample(run, kind, n);
      if (server.handle.child.exitCode !== null)
        throw new Error("calque dev exited during the schema samples");
      return sample;
    };
    for (let n = 0; n < run.plan.warmups; n += 1)
      schema.push(await take("warmup", n));
    const judgedSchema = await takeSamples(
      {
        warmups: 0,
        judged: run.plan.cold,
        retakes: RETAKES,
        valueMs: (sample: SchemaResult) => sample.reachedMs,
      },
      (n) => take("schema", n),
      (sample, { retake }) => settleSchema(run, sample, retake),
    );
    schema.push(...judgedSchema.samples);
    schemaRetaken = judgedSchema.retaken;
    for (let n = 0; n < run.plan.traced; n += 1)
      schema.push(await take("traced", n));
    // The load moved the issue panel, so the realtime session needs a
    // reference of the page as it is now.
    log("reading PostgreSQL after the schema samples");
    run.source = readSourceState(run.tables, run.sourceEnvironment);
    run.queryExpectation = readQueryExpectation(run.sourceEnvironment);
    log("reference pass after the schema samples");
    await referencePass(run, "reference-after-schema");
  } else {
    for (let n = 0; n < run.plan.warmups; n += 1) {
      const sample = await coldSample(run, "warmup", n);
      settleCold(run, sample, null);
      warmups.push(sample);
    }
    const bursts =
      run.options.burst === undefined
        ? null
        : new Bursts(run.options.burst, "cold", BURST_VISITS_COLD, () => {
            if (!run.server || run.server.pid === null)
              throw new Error("a burst needs calque running on this host");
            return {
              start: backgroundStart(run, run.server),
              calquePid: run.server.pid,
            };
          });
    taken = await takeSamples(
      {
        warmups: 0,
        judged: run.plan.cold,
        retakes: RETAKES,
        valueMs: (sample: ColdResult) => sample.reachedMs,
      },
      async (n) => {
        await bursts?.beforeVisit(n);
        return coldSample(run, "cold", n);
      },
      (sample, { retake }) => settleCold(run, sample, retake),
    );
    for (let n = 0; n < run.plan.traced; n += 1) {
      const sample = await coldSample(run, "traced", n);
      settleCold(run, sample, null);
      traced.push(sample);
    }
    await bursts?.settled(run);
    const afterCold = readSourceState(run.tables, run.sourceEnvironment);
    movedTables = Object.keys(run.source.digests).filter(
      (collection) =>
        afterCold.digests[collection] !== run.source?.digests[collection],
    );
  }
  const cold = taken.judged;
  if (run.plan.emptyPages > 0) log("empty pages");
  const emptyPageRss = await emptyPagePeaks(run);
  log("realtime");
  const realtime = await realtimeSession(run);
  const kernelFailure = run.shaper?.checkAfter() ?? null;
  const after = run.shaper?.checks.after ?? null;
  if (after) log(kernelLine("after the last sample", after));
  else if (kernelFailure !== null) log(kernelFailure);
  const preflight = judgePreflight(
    run.options.network,
    cold.map((sample) => ({ name: sample.name, requests: sample.requests })),
  );
  if (run.shaper) log(preflightLine(preflight));
  const pageCoding = judgePageCoding(
    run.pageOrigin,
    cold.map((sample) => ({ name: sample.name, requests: sample.requests })),
  );
  log(pageCodingLine(pageCoding));
  const edgeProtocol = judgeEdgeProtocol(
    run.options.edge,
    cold.map((sample) => ({ name: sample.name, requests: sample.requests })),
  );
  log(edgeProtocolLine(edgeProtocol));
  const artifactObject = judgeArtifactObject(
    expectedObject(run),
    cold.map((sample) => ({
      name: sample.name,
      requests: sample.requests,
      storeHit: sample.storedRows.hit,
      ...(sample.expectedObjectUrl === null
        ? {}
        : { expectedUrl: sample.expectedObjectUrl }),
    })),
  );
  log(artifactObjectLine(artifactObject));
  const shapingFailure =
    [realtime.shapingFailure, kernelFailure]
      .filter((failure) => failure !== null)
      .join("; ") || null;

  const incorrect =
    early.some((sample) => sample.verdict === "INCORRECT") ||
    cold.some((sample) => sample.verdict === "INCORRECT") ||
    cold.some((sample) => sample.query?.verdict === "INCORRECT") ||
    cold.some((sample) => sample.group?.verdict === "INCORRECT") ||
    traced.some((sample) => sample.verdict === "INCORRECT") ||
    realtime.probes.some((sample) => sample.verdict === "INCORRECT") ||
    realtime.underLoad.some((sample) => sample.verdict === "INCORRECT") ||
    schema.some((sample) => sample.verdict === "INCORRECT") ||
    realtime.finalProblems.length > 0;
  const correctnessFailed = incorrect || movedTables.length > 0;
  const passedCold = cold.filter((sample) => sample.verdict === "PASS");
  const measurements = {
    preparationsMs: preparations,
    coldMs: cold.map((sample) =>
      rankedValue({ verdict: sample.verdict, valueMs: sample.coldMs }),
    ),
    coldRetaken: taken.retaken,
    commitMs: realtime.probes.map((sample) =>
      rankedValue({ verdict: sample.verdict, valueMs: sample.upperMs }),
    ),
    commitRetaken: realtime.retaken,
    // A sample taken again measured the page as well as any other.
    peakRssBytes: [
      ...taken.samples.map((sample) => sample.peakRssBytes),
      realtime.peakRssBytes,
    ],
    longestTaskMs: [
      ...taken.samples.map((sample) => sample.longestTaskMs),
      realtime.longestTaskMs,
    ],
    achievedRowChangesPerSecond: realtime.rowChangesPerSecond,
    correctnessFailed,
    realtimeVoided: realtime.voidReason !== null,
  };
  const rows = thresholdRows(measurements);
  // Reported, not judged: no threshold reads the query, byte or link readings.
  const queryMs = cold.map((sample) =>
    rankedValue({
      verdict: sample.query?.verdict ?? "DNC",
      valueMs: sample.query?.queryMs ?? null,
    }),
  );
  // A candidate's other requests to its own origin are its sync traffic.
  const syncOrigin =
    run.candidate === null
      ? null
      : new URL(run.candidate.run.syncOrigin).origin;
  const wire = passedCold.map((sample) =>
    wireByPurpose(sample.requests, syncOrigin, sample.webSockets),
  );
  // The link's rate where the run set one, in Chrome's emulation or the
  // kernel shaper; `above_wire_ms` is null where it did not.
  const linkMegabitsPerSecond = run.options.network?.megabitsPerSecond ?? null;
  const aboveWire = cold.map((sample) =>
    aboveWireMs(
      {
        verdict: sample.verdict,
        valueMs: sample.coldMs,
        totalBytes: wireByPurpose(
          sample.requests,
          syncOrigin,
          sample.webSockets,
        ).total,
      },
      linkMegabitsPerSecond,
    ),
  );
  const milestone = (name: string) =>
    distribution(
      passedCold.map((sample) => {
        const value = sample.coldLoad?.[name];
        return typeof value === "number" ? value : null;
      }),
    );
  const reasons = directionalReasons(run.readings);
  const unjudged = [
    ...unjudgedReasons(run.options),
    ...artifactObjectReasons(artifactObject),
  ];
  return {
    rows: Object.fromEntries(
      SEED_ORDER.map((table) => [table, counted.get(table) ?? 0]),
    ),
    seed: { ms: seedMs, autovacuumWaitMs },
    correctness: {
      failed: correctnessFailed,
      incorrectSamples: incorrect,
      tablesMovedDuringColdSamples: movedTables,
      finalOracle: realtime.finalOracle,
      finalProblems: realtime.finalProblems,
      finalFailure: realtime.finalFailure,
    },
    verdicts: {
      cold: cold.map((sample) => sample.verdict),
      query: cold.map((sample) => sample.query?.verdict ?? "DNC"),
      ...(referenceOf(run).chartRoi === null
        ? {}
        : { group: cold.map((sample) => sample.group?.verdict ?? "DNC") }),
      traced: traced.map((sample) => sample.verdict),
      ...(run.options.earlyVisits === undefined
        ? {}
        : { early: early.map((sample) => sample.verdict) }),
      probes: realtime.probes.map((sample) => sample.verdict),
      schema: schema.map((sample) => sample.verdict),
      underLoad: realtime.underLoad.map((sample) => sample.verdict),
    },
    retaken: {
      cold: taken.retaken,
      probes: realtime.retaken,
      ...(run.options.schemaChange === undefined
        ? {}
        : { schema: schemaRetaken }),
    },
    artifactRetries: {
      ...(run.options.earlyVisits === undefined
        ? {}
        : { early: withRetryMarks(early) }),
      warmup: withRetryMarks(warmups),
      cold: withRetryMarks(taken.samples),
      traced: withRetryMarks(traced),
      realtime: realtime.artifactRetryMarks.length > 0 ? 1 : 0,
    },
    browserSessions: {
      sessions: run.launches.length,
      relaunched: run.launches.filter((launches) => launches > 1).length,
    },
    server_preparation_ms: distribution(preparations),
    ...(run.candidate === null
      ? {}
      : {
          candidate: {
            arm: run.candidate.candidate.arm,
            pageOrigin: new URL(run.candidate.run.pageOrigin).origin,
            syncOrigin: new URL(run.candidate.run.syncOrigin).origin,
            preparation: preparationSummary(completeSets),
          },
        }),
    hold,
    tail,
    recut,
    // What calque planned for the run's own request after the hold, or after
    // the tail's re-cuts.
    calqueArtifact:
      run.calqueArtifact === null
        ? null
        : {
            artifactId: run.calqueArtifact.artifactId,
            encoding: run.calqueArtifact.encoding,
            encodedBytes: run.calqueArtifact.encodedBytes,
            objectUrl: redactedUrl(run.calqueArtifact.downloadUrl),
          },
    complete_stable_paint_ms: distribution(measurements.coldMs),
    commit_to_stable_paint_ms: distribution(measurements.commitMs),
    // First visits taken while the load ran; reported, not judged.
    ...(run.plan.underLoad === 0
      ? {}
      : { cold_under_load: underLoadSummary(realtime.underLoad) }),
    // Each cold sample's paint minus the time its bytes need on the link;
    // reported, not judged: no threshold reads it.
    above_wire_ms:
      linkMegabitsPerSecond === null ? null : distribution(aboveWire),
    milestones: {
      readyAt: milestone("readyAt"),
      firstWindowAt: milestone("firstWindowAt"),
      gridPaintedAt: milestone("gridPaintedAt"),
      chartAt: milestone("chartAt"),
      issueAt: milestone("issueAt"),
    },
    // `unfinishedWire` is the part of `wire` that is a lower bound.
    bytes: {
      wire: distribution(passedCold.map((sample) => sample.wireBytes)),
      unfinishedWire: distribution(
        passedCold.map((sample) => sample.unfinishedWireBytes),
      ),
      declaredBody: distribution(
        passedCold.map((sample) => sample.declaredBodyBytes),
      ),
      decodedBody: distribution(
        passedCold.map((sample) => sample.decodedBodyBytes),
      ),
      // Encoded bytes by what they carried, one figure per passed cold sample.
      byPurpose: {
        plan: distribution(wire.map((bytes) => bytes.plan)),
        artifact: distribution(wire.map((bytes) => bytes.artifact)),
        catchUp: distribution(wire.map((bytes) => bytes.catchUp)),
        page: distribution(wire.map((bytes) => bytes.page)),
        ...(syncOrigin === null
          ? {}
          : { sync: distribution(wire.map((bytes) => bytes.sync ?? 0)) }),
        total: distribution(wire.map((bytes) => bytes.total)),
      },
    },
    // One interaction on each judged cold sample's loaded page, from its first
    // input event to the stable paint of its result; reported, not judged.
    post_load_query_ms: distribution(queryMs),
    post_load_query: {
      interaction: QUERY_VIEW,
      expectedMatches: run.queryExpectation?.rows ?? null,
    },
    // The Chart control set to the events' counts after the query, on a
    // candidate's page; reported, not judged.
    ...(referenceOf(run).chartRoi === null
      ? {}
      : {
          post_load_group_ms: distribution(
            cold.map((sample) =>
              rankedValue({
                verdict: sample.group?.verdict ?? "DNC",
                valueMs: sample.group?.groupMs ?? null,
              }),
            ),
          ),
          post_load_group: {
            interaction: GROUP_VIEW,
            expectedSegments: run.queryExpectation?.eventCounts.length ?? null,
          },
        }),
    traced: traced.map((sample) => sample.trace),
    browser_process_tree_peak_rss_bytes: measurements.peakRssBytes,
    // The same browser on a blank page, sampled the same way; reported.
    empty_page_peak_rss_bytes: emptyPageRss,
    main_thread_long_task_ms: measurements.longestTaskMs,
    achievedRowChangesPerSecond: realtime.rowChangesPerSecond,
    // `shaped: null` where the witness does not apply.
    shaping: realtime.shaping,
    shapingFailure,
    engagement: realtime.engagement,
    // Why the network memory guard voided the realtime session, or null.
    realtimeVoid: realtime.voidReason,
    // `shaped: null`, with its reason, outside a kernel-shaped run or where a
    // judged cold sample's ledger does not show the preflight.
    preflight,
    // `brotli: null`, with its reason, where a judged cold sample's ledger
    // shows no page response.
    pageCoding,
    // `h2: null`, with its reason, without the edge or where a judged cold
    // sample's ledger shows no response.
    edgeProtocol,
    // `one: null`, with its reason, where the run expects no artifact object.
    artifactObject,
    // Which judged cold samples' pages had a key, read their stored copy,
    // stored one, downloaded an artifact and took their scripts from cache.
    storedRows: storedRowsSummary(cold),
    screenshotCalibration: referenceOf(run).screenshotCalibration,
    thresholds: rows,
    passes:
      runPasses(rows, correctnessFailed, unjudged.length > 0) &&
      realtimePasses({ finalFailure: realtime.finalFailure, shapingFailure }),
    directional: {
      label: run.options.smoke || unjudged.length > 0 || reasons.length > 0,
      reasons: [
        ...(run.options.smoke ? ["smoke run"] : []),
        ...unjudged,
        ...reasons,
      ],
    },
    ...(servedBrotli(run) === null ? {} : { brotli: brotliSummary(cold) }),
    ...(run.options.schemaChange === undefined
      ? {}
      : {
          schema: schemaSummary(
            run.options.schemaChange,
            schema,
            schemaRetaken,
          ),
        }),
  };
}
