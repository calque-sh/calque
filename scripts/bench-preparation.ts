/**
 * A candidate's preparations (`--candidate`): started on empty storage and
 * timed to its own readiness and to the complete set its reader holds, with
 * the CPU and memory its containers and PostgreSQL's took on the way and the
 * storage it holds at the end.
 */
import { spawnSync } from "node:child_process";
import { join } from "node:path";
import {
  type CalqueServer,
  PREPARATION_TIMEOUT_MS,
  readClientEnv,
} from "./bench-calque.ts";
import {
  type CandidateStorage,
  type CgroupSpan,
  containerSpans,
  planRepresentations,
  readCalquePlan,
  readStorage,
  type ServiceCandidate,
} from "./bench-candidate.ts";
import {
  candidateContainers,
  type Run,
  type RunCandidate,
  showPage,
} from "./bench-context.ts";
import { hrtimeMs } from "./bench-host.ts";
import { withDeadline } from "./bench-launch.ts";
import { type Connection, requestPlan } from "./bench-page-server.ts";
import { POSTGRES_IMAGE } from "./bench-postgres.ts";
import { distribution } from "./bench-results.ts";
import { parsePrivateClientEnvironment } from "./demo.ts";

/** The database the seed fills, which no candidate's storage counts. */
const SOURCE_DATABASE = "calque_dev";

/** One preparation's M1 readings. */
export interface CompleteSet {
  /** From spawning the containers to the first success of the candidate's readiness check. */
  readonly readyMs: number | null;
  /** From the same start to the reader holding every row of the source. */
  readonly completeSetMs: number | null;
  /**
   * Under `--first-set`, from the same start to the reader holding every row
   * from the first artifact calque published, read once it was ready; null
   * where that read failed, and the complete set where it found the final
   * artifacts.
   */
  readonly firstSetMs?: number | null;
  /** The artifacts the reader read, as `planRepresentations` names them; null where it read none. */
  readonly representations?: readonly string[] | null;
  /** Each table's rows as the reader counted them, or null where it read none. */
  readonly rows: Readonly<Record<string, number>> | null;
  readonly failure: string | null;
  /** From the start to the complete set, or to the failure. */
  readonly containers: readonly CgroupSpan[];
  /** Each container's image, by its id. */
  readonly images: Readonly<Record<string, string | null>>;
  /** What the candidate holds at the complete set; null where it never held one. */
  readonly storage: CandidateStorage | null;
}

/**
 * The problems with a reader's counts, keyed by table with or without its
 * schema, against the source's.
 */
export function readerCountProblems(
  rows: Readonly<Record<string, number>>,
  source: ReadonlyMap<string, number>,
): string[] {
  const read = new Map<string, number>();
  for (const [name, count] of Object.entries(rows)) {
    const table = name.split(".").at(-1) ?? name;
    read.set(table, (read.get(table) ?? 0) + count);
  }
  return [
    ...[...source]
      .filter(([table, expected]) => (read.get(table) ?? 0) !== expected)
      .map(
        ([table, expected]) =>
          `${table}: read ${String(read.get(table) ?? 0)} of ${String(expected)}`,
      ),
    ...[...read.keys()]
      .filter((table) => !source.has(table))
      .map((table) => `${table}: no table of the source`),
  ];
}

function imageOf(container: string): string | null {
  const result = spawnSync(
    "docker",
    ["inspect", "--type", "container", "--format", "{{.Image}}", container],
    { encoding: "utf8" },
  );
  return result.status === 0 ? result.stdout.trim() : null;
}

/** The containers' use from `startedMs` until now, once the sampler has a tick after it. */
async function spans(
  run: Run,
  candidate: RunCandidate,
  startedMs: number,
  endedMs: number,
): Promise<Pick<CompleteSet, "containers" | "images">> {
  await candidate.sampler.settle();
  const names = candidateContainers(run);
  return {
    containers: containerSpans(candidate.sampler, names, startedMs, endedMs),
    images: Object.fromEntries(names.map((name) => [name, imageOf(name)])),
  };
}

function storageOf(run: Run): CandidateStorage {
  return readStorage(
    POSTGRES_IMAGE,
    candidateContainers(run),
    SOURCE_DATABASE,
    run.adminEnvironment,
  );
}

function message(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/**
 * A service candidate's preparation `n`: its storage emptied, then started,
 * waited for, its page shown and read whole. Leaves it serving.
 */
export async function prepareService(
  run: Run,
  candidate: RunCandidate & { readonly candidate: ServiceCandidate },
  source: ReadonlyMap<string, number>,
  n: number,
): Promise<CompleteSet> {
  const { candidate: service, run: candidateRun } = candidate;
  await service.destroy(candidateRun);
  const logPath = join(run.directory, "logs", `prepare-${String(n)}.log`);
  const started = hrtimeMs();
  let readyMs: number | null = null;
  let completeSetMs: number | null = null;
  let rows: Readonly<Record<string, number>> | null = null;
  let failure: string | null = null;
  try {
    await withDeadline(
      service.start(candidateRun, logPath),
      `${service.arm} readiness`,
      PREPARATION_TIMEOUT_MS,
    );
    readyMs = hrtimeMs() - started;
    // The page server answers the candidate's own routes from here, such as
    // a query endpoint its sync server calls for the reader.
    showPage(run);
    rows = await withDeadline(
      service.read(candidateRun),
      `complete set from ${service.arm}'s reader`,
      PREPARATION_TIMEOUT_MS - readyMs,
    );
    const problems = readerCountProblems(rows, source);
    if (problems.length === 0) completeSetMs = hrtimeMs() - started;
    else failure = `the reader's counts are wrong: ${problems.join("; ")}`;
  } catch (error) {
    failure = message(error);
  }
  const ended = hrtimeMs();
  return {
    readyMs,
    completeSetMs,
    rows,
    failure,
    ...(await spans(run, candidate, started, ended)),
    storage: completeSetMs === null ? null : storageOf(run),
  };
}

/**
 * A calque candidate's complete set once its hold has seen the artifact the
 * cold samples receive published: the plan for the page's own request, and
 * every artifact it selects downloaded whole over loopback.
 */
export async function readCalqueSet(
  run: Run,
  candidate: RunCandidate,
  server: CalqueServer,
  source: ReadonlyMap<string, number>,
  startedMs: number,
  readyMs: number,
): Promise<CompleteSet> {
  const { completeSetMs, rows, failure, representations } =
    await readCalqueRows(run, server, source, startedMs);
  const ended = hrtimeMs();
  return {
    readyMs,
    completeSetMs,
    representations,
    rows,
    failure,
    ...(await spans(run, candidate, startedMs, ended)),
    storage: completeSetMs === null ? null : storageOf(run),
  };
}

/**
 * The plan calque serves now, read whole as `readCalquePlan` reads it, the
 * artifacts it selects, and the time from `startedMs` to the reader holding
 * every row of the source.
 */
export async function readCalqueRows(
  run: Run,
  server: CalqueServer,
  source: ReadonlyMap<string, number>,
  startedMs: number,
): Promise<{
  readonly completeSetMs: number | null;
  readonly rows: Readonly<Record<string, number>> | null;
  readonly failure: string | null;
  readonly representations: readonly string[] | null;
}> {
  let completeSetMs: number | null = null;
  let rows: Readonly<Record<string, number>> | null = null;
  let failure: string | null = null;
  let representations: readonly string[] | null = null;
  try {
    const settings = parsePrivateClientEnvironment(
      readClientEnv(server, run.stateDirectory),
    );
    const connection: Connection = {
      endpoint: `${server.publicEndpoint}/`,
      bearerToken: settings.bearerToken,
    };
    const plan = await requestPlan(connection, `${server.endpoint}/`);
    representations = planRepresentations(plan);
    rows = await readCalquePlan(plan, server.endpoint);
    const problems = readerCountProblems(rows, source);
    if (problems.length === 0) completeSetMs = hrtimeMs() - startedMs;
    else failure = `the plan's counts are wrong: ${problems.join("; ")}`;
  } catch (error) {
    failure = message(error);
  }
  return { completeSetMs, rows, failure, representations };
}

/**
 * Whether a `--first-set` read found the artifacts the final read did, so
 * that it read no earlier artifact.
 */
export function firstIsFinal(
  first: readonly string[] | null,
  final: readonly string[] | null | undefined,
): boolean {
  return (
    first !== null &&
    final !== null &&
    final !== undefined &&
    first.length === final.length &&
    first.every((representation, n) => representation === final[n])
  );
}

/** A preparation that never reached readiness: its spans to the failure, and no set. */
export async function unreadySet(
  run: Run,
  candidate: RunCandidate,
  startedMs: number,
  failure: string,
): Promise<CompleteSet> {
  return {
    readyMs: null,
    completeSetMs: null,
    rows: null,
    failure,
    ...(await spans(run, candidate, startedMs, hrtimeMs())),
    storage: null,
  };
}

function median(values: readonly (number | null)[]): number | null {
  return distribution(values).p50;
}

/**
 * M1 over a run's preparations: the distributions of `ready_ms` and
 * `complete_set_ms`, and the median of each container's CPU seconds and
 * peak memory, and of each storage reading.
 */
export function preparationSummary(sets: readonly CompleteSet[]) {
  const names = [
    ...new Set(
      sets.flatMap((set) => set.containers.map((span) => span.container)),
    ),
  ];
  const ofContainer = (
    name: string,
    read: (span: CgroupSpan) => number | null,
  ) =>
    median(
      sets.map((set) => {
        const span = set.containers.find((each) => each.container === name);
        return span === undefined ? null : read(span);
      }),
    );
  const storageKeys = (
    pick: (
      storage: CandidateStorage,
    ) => Readonly<Record<string, number | null>>,
  ) => [
    ...new Set(
      sets.flatMap((set) =>
        set.storage === null ? [] : Object.keys(pick(set.storage)),
      ),
    ),
  ];
  const storageMedian = (
    pick: (
      storage: CandidateStorage,
    ) => Readonly<Record<string, number | null>>,
  ) =>
    Object.fromEntries(
      storageKeys(pick).map((key) => [
        key,
        median(
          sets.map((set) =>
            set.storage === null ? null : (pick(set.storage)[key] ?? null),
          ),
        ),
      ]),
    );
  return {
    ready_ms: distribution(sets.map((set) => set.readyMs)),
    complete_set_ms: distribution(sets.map((set) => set.completeSetMs)),
    ...(sets.some((set) => set.firstSetMs !== undefined)
      ? {
          first_complete_set_ms: distribution(
            sets.map((set) => set.firstSetMs ?? null),
          ),
        }
      : {}),
    cpuSeconds: Object.fromEntries(
      names.map((name) => [name, ofContainer(name, (span) => span.cpuSeconds)]),
    ),
    peakMemoryBytes: Object.fromEntries(
      names.map((name) => [
        name,
        ofContainer(name, (span) => span.peakMemoryBytes),
      ]),
    ),
    storage: {
      volumes: storageMedian((storage) => storage.volumes),
      databases: storageMedian((storage) => storage.databases),
      slots: storageMedian((storage) => storage.slots),
    },
  };
}
