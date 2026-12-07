/**
 * `pnpm bench:ab`: two calque builds on one metric, on this host, in
 * counterbalanced blocks, judged under the comparisons' rule.
 *
 *   pnpm bench:ab -- --metric <metric> --candidate <module> [--a <worktree>]
 *     [--b <worktree>] [--a-args "<bench arguments>"]
 *     [--b-args "<bench arguments>"] [--blocks <even n>] [--samples <n>]
 *   pnpm bench:ab -- --judge <ab.json> [--metric <metric>]
 *
 * Each arm is a worktree, this one unless named, and its own bench arguments.
 * `--candidate` names the comparisons' calque candidate module, at the same
 * path in each worktree. Each arm's calque image is built once, from its
 * worktree, and every block runs that image by id. The blocks run A, B, B, A,
 * and so on for each further four: one `pnpm bench` from the arm's worktree,
 * with the candidate, on the kernel-shaped 100/30 network, with `--samples`
 * judged samples of the metric, unjudged pages read by digest unless an arm
 * names its own `--oracle`, and no empty pages. The run holds
 * /tmp/calque-heavy.lock throughout, waiting for it first, and reads the
 * Docker VM's free disk and OOM kills before, during and after each block.
 *
 * The reading is the comparisons' rule with A in CALQUE's place: d is B's
 * median less A's, over the judged samples, a non-PASS sample ranked +inf; e
 * is the largest of each arm's range of block medians and the half-width of a
 * bootstrap 95% interval of d (10,000 resamples, mulberry32 seeded with 4).
 * B is slower where d > e, faster where -d > e, and otherwise not
 * distinguishable. An arm has no result when one of its blocks failed a check
 * the comparisons' judge applies to CALQUE: correctness, the shaper, the
 * edge's protocol, an engagement clause, or the Docker VM (an OOM kill, under
 * 2 GiB free, or a missing reading); when more than a tenth of its samples
 * are INVALID_RUN for the instrument's reasons; and, for M4, when B's mean
 * writer rate is under 0.9 of A's.
 * A block whose checks held runs once more after the last block, and that run
 * is read in its place, when another container in the Docker VM started,
 * restarted, stopped, was killed, died or ran out of memory during a sample
 * the metric reads or in the minute before it (`bench-docker-events.ts`),
 * when its container events went unread, for M2, M3 and M4 when the host's
 * network changed during such a sample or in the second before it
 * (`bench-network-changes.ts`), or, for M4, when its writer ran under 200
 * transactions a second. The run again is read as it ran, disturbed or not,
 * unless its events went unread or its writer missed the rate: then its arm
 * has no result. Network changes that went unread rerun nothing, since only
 * macOS logs them; the read-out says so. Both runs stay in ab.json and the
 * read-out.
 * The answer is directional and holds for this host only: it says whether B
 * differs from A on this metric here, and is never a comparison's verdict nor
 * a statement about another system.
 */
import {
  type ChildProcess,
  execFile,
  spawn,
  spawnSync,
} from "node:child_process";
import { createHash } from "node:crypto";
import {
  createWriteStream,
  existsSync,
  mkdirSync,
  readFileSync,
  rmdirSync,
  writeFileSync,
} from "node:fs";
import { loadavg } from "node:os";
import { dirname, join, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const LOCK = "/tmp/calque-heavy.lock";
const LOCK_WAIT_MS = 2 * 60 * 60 * 1000;
const COMMON = ["--network", "shaped:100/30", "--empty-pages", "0"];
const RESAMPLES = 10_000;
const SEED = 4;
const MIN_TRANSACTIONS_PER_SECOND = 200;
const RATE_SHARE = 0.9;
const LOST_FREE_KIB = 2 * 1_048_576;
const VM_EVERY_MS = 30_000;

/** The metrics an A/B reads, the samples each reads them from, and the bench arguments that take them. */
const METRICS = Object.freeze({
  M1: {
    title: "M1(b) complete_set_ms",
    record: "prepare",
    arguments: (samples: number) => [
      "--judged",
      "1",
      "--probes",
      "1",
      "--preparations",
      String(samples),
    ],
  },
  M1first: {
    title: "M1(b) first complete set, first_complete_set_ms",
    record: "prepare",
    arguments: (samples: number) => [
      ...METRICS.M1.arguments(samples),
      "--first-set",
    ],
  },
  M2: {
    title: "M2 first visit complete_stable_paint_ms",
    record: "cold",
    arguments: (samples: number) => [
      "--judged",
      String(samples),
      "--probes",
      "1",
      "--preparations",
      "1",
    ],
  },
  M3: {
    title: "M3 returning visit complete_stable_paint_ms",
    record: "cold",
    // calque re-cuts at most every 15 s, not 60, so the wait before each
    // returning visit is a quarter as long; an arm may set its own.
    arguments: (samples: number) => [
      ...METRICS.M2.arguments(samples),
      "--returning",
      "--between-visits",
      "1000",
      "--recut-min-interval",
      "15",
    ],
  },
  M4: {
    title: "M4 commit_to_stable_paint_ms",
    record: "probe",
    arguments: (samples: number) => [
      "--realtime-only",
      "--judged",
      String(samples),
    ],
  },
  M5a: {
    title: "M5(a) post_load_query_ms",
    record: "cold",
    arguments: (samples: number) => METRICS.M2.arguments(samples),
  },
  M5b: {
    title: "M5(b) post_load_group_ms",
    record: "cold",
    arguments: (samples: number) => METRICS.M2.arguments(samples),
  },
} as const);

export type MetricId = keyof typeof METRICS;

/**
 * A block's `pnpm bench` arguments before its candidate. Unjudged pages are
 * read by digest unless the arm names its `--oracle`, and an arm's
 * `--recut-min-interval` replaces the metric's.
 */
export function blockArguments(
  metric: MetricId,
  samples: number,
  armArguments: readonly string[],
): string[] {
  const own = armArguments.includes("--recut-min-interval");
  const fromMetric = METRICS[metric].arguments(samples);
  const at = fromMetric.indexOf("--recut-min-interval");
  return [
    ...COMMON,
    ...(armArguments.includes("--oracle") ? [] : ["--oracle", "digest"]),
    ...(own && at >= 0
      ? [...fromMetric.slice(0, at), ...fromMetric.slice(at + 2)]
      : fromMetric),
    ...armArguments,
  ];
}

/** The arm block k, counted from 0, runs: A, B, B, A, and again for each further four. */
export function armOf(k: number): "A" | "B" {
  return k % 4 === 0 || k % 4 === 3 ? "A" : "B";
}

/** The judged samples a block's bench arguments plan, as the bench plans them. */
export function plannedCounts(argv: readonly string[]): {
  readonly cold: number;
  readonly probes: number;
  readonly preparations: number;
  readonly returning: boolean;
} {
  const count = (flag: string) => {
    const at = argv.indexOf(flag);
    const value = at < 0 ? Number.NaN : Number(argv[at + 1]);
    return Number.isSafeInteger(value) ? value : null;
  };
  const judged = count("--judged") ?? 0;
  return {
    cold: argv.includes("--realtime-only") ? 0 : judged,
    probes: count("--probes") ?? judged,
    preparations: count("--preparations") ?? 1,
    returning: argv.includes("--returning"),
  };
}

/** The bench a block runs, while it runs. */
let running: ChildProcess | null = null;

const isMetric = (text: string): text is MetricId =>
  Object.hasOwn(METRICS, text);

interface Sample {
  readonly value: number;
  readonly verdict: string;
  readonly invalid?: unknown;
}

const PAINTED_EARLY = "painted before the working set was complete";

/** Whether a sample is INVALID_RUN for the instrument's reasons, as the comparisons' judge reads it. */
function instrumentInvalid(sample: Sample): boolean {
  if (sample.verdict !== "INVALID_RUN") return false;
  const reasons = (Array.isArray(sample.invalid) ? sample.invalid : []).map(
    (reason: unknown) =>
      typeof reason === "string" ? reason : field(reason, "reason"),
  );
  return reasons.some((reason) => reason !== PAINTED_EARLY);
}

type Json = Record<string, unknown>;

function json(path: string): Json | null {
  return existsSync(path)
    ? (JSON.parse(readFileSync(path, "utf8")) as Json)
    : null;
}

const field = (record: unknown, ...path: string[]): unknown =>
  path.reduce<unknown>(
    (value, key) =>
      value !== null && typeof value === "object"
        ? (value as Json)[key]
        : undefined,
    record,
  );

const ranked = (verdict: unknown, value: unknown): number =>
  verdict === "PASS" && typeof value === "number" ? value : Infinity;

/**
 * The `expected` judged samples of `metric` a run directory holds, in order,
 * a DNC for each it does not hold, as the comparisons' judge counts a missing
 * sample. Cold samples and preparations are read at 0 to `expected` - 1 only,
 * as the judge reads them, so a retake past them is not read; probes are
 * every one that is not a warm-up.
 */
export function metricSamples(
  directory: string,
  metric: MetricId,
  expected: number,
): Sample[] {
  const read = samplesOf(directory, metric, expected);
  return [
    ...read,
    ...Array.from({ length: Math.max(0, expected - read.length) }, () => ({
      value: Infinity,
      verdict: "DNC",
    })),
  ];
}

const sampleRecord = (directory: string, name: string) =>
  json(join(directory, "samples", `${name}.json`));

function samplesOf(
  directory: string,
  metric: MetricId,
  expected: number,
): Sample[] {
  const each = (prefix: string): Json[] => {
    const found: Json[] = [];
    for (let n = 0; prefix === "probe" || n < expected; n += 1) {
      const record = sampleRecord(directory, `${prefix}-${String(n)}`);
      if (record === null) {
        if (prefix === "probe") return found;
        continue;
      }
      found.push(record);
    }
    return found;
  };
  const from = (records: Json[], verdict: string[], value: string[]) =>
    records.map((record) => {
      const v = field(record, ...verdict);
      return {
        value: ranked(v, field(record, ...value)),
        verdict: typeof v === "string" ? v : "DNC",
        invalid: field(record, ...verdict.slice(0, -1), "invalid"),
      };
    });
  switch (metric) {
    case "M1":
      return from(each("prepare"), ["verdict"], ["complete_set_ms"]);
    case "M1first":
      // A first read that found the final artifacts read its complete set.
      return each("prepare").map((record) => {
        const value = field(
          record,
          record["first_is_final"] === true
            ? "complete_set_ms"
            : "first_complete_set_ms",
        );
        return {
          value: typeof value === "number" ? value : Infinity,
          verdict: typeof value === "number" ? "PASS" : "DNC",
        };
      });
    case "M2":
    case "M3":
      return from(each("cold"), ["verdict"], ["complete_stable_paint_ms"]);
    case "M4":
      return from(
        each("probe").filter((probe) => probe["warmup"] !== true),
        ["verdict"],
        ["commit_to_stable_paint_ms"],
      );
    case "M5a":
      return from(each("cold"), ["query", "verdict"], ["query", "query_ms"]);
    case "M5b":
      return from(each("cold"), ["group", "verdict"], ["group", "group_ms"]);
  }
}

/** The bench arguments that choose where the sync server is served. */
const TOPOLOGY_ARGUMENTS: readonly string[] = [
  "--no-edge",
  "--own-origin",
  "--same-origin",
];

/**
 * Where a run served the sync server, as its summary's edge record says: a
 * record without `sameOrigin` predates the page's origin as the default, and
 * gave the sync server its own.
 */
function topology(directory: string): string {
  const edge = field(json(join(directory, "summary.json")), "plan", "edge");
  if (edge === null || edge === undefined) return "no edge";
  return field(edge, "sameOrigin") === true
    ? "the page's origin"
    : "its own origin";
}

/** Whether a run's preparations read a first complete set (`--first-set`). */
function readsFirstSet(directory: string): boolean {
  const first = sampleRecord(directory, "prepare-0");
  return (
    first !== null &&
    ("first_complete_set_ms" in first || first["first_is_final"] === true)
  );
}

/**
 * Why a run is no result, or null: its correctness, its shaper's checks and
 * its edge's protocol, read as the comparisons' judge reads them.
 */
export function blockFailure(directory: string): string | null {
  const summary = json(join(directory, "summary.json"));
  if (summary === null) return "no summary.json";
  if (field(summary, "browserExit", "cause") === "host-memory")
    return "the browser was lost to host memory";
  const shapingFailure = field(summary, "result", "shapingFailure");
  if (shapingFailure) return `the shaper's checks: ${String(shapingFailure)}`;
  if (field(summary, "result", "shaping", "shaped") === false)
    return "the shaper's checks did not hold";
  if (field(summary, "result", "edgeProtocol", "h2") === false)
    return `the edge protocol check: ${String(field(summary, "result", "edgeProtocol", "reason"))}`;
  return correctnessFailure(summary);
}

function correctnessFailure(summary: Json): string | null {
  const correctness = field(summary, "result", "correctness") as
    Json | undefined;
  if (!correctness) return "no correctness reading";
  if (correctness["incorrectSamples"]) return "an INCORRECT sample";
  const moved = correctness["tablesMovedDuringColdSamples"];
  if (Array.isArray(moved) && moved.length > 0)
    return `moved digests: ${moved.join(", ")}`;
  if (field(correctness, "finalOracle", "passed") === false)
    return "the final oracle failed";
  if (correctness["failed"]) return "the correctness check failed";
  return null;
}

interface Disturbance {
  readonly sample: string;
  readonly events: readonly {
    readonly atMs: number;
    readonly action: string;
    readonly container: string;
  }[];
}

/** The samples of `metric` another container disturbed, as the run's summary.json records them. */
function disturbances(directory: string, metric: MetricId): Disturbance[] {
  return disturbedIn(directory, metric, "dockerEvents") as Disturbance[];
}

/**
 * The metrics a network change can move: a visit's paint and a probe's. A
 * preparation never reaches the browser, and M5 times queries over rows
 * already in the page.
 */
const NETWORK_BOUND: ReadonlySet<MetricId> = new Set(["M2", "M3", "M4"]);

/** The samples of `metric` a host network change disturbed, as the run's summary.json records them. */
function networkDisturbances(
  directory: string,
  metric: MetricId,
): { readonly sample: string }[] {
  return NETWORK_BOUND.has(metric)
    ? disturbedIn(directory, metric, "networkChanges")
    : [];
}

function disturbedIn(
  directory: string,
  metric: MetricId,
  record: "dockerEvents" | "networkChanges",
): { readonly sample: string }[] {
  const disturbed = field(
    json(join(directory, "summary.json")),
    record,
    "disturbed",
  );
  const kind = new RegExp(`^${METRICS[metric].record}-\\d+$`, "u");
  return Array.isArray(disturbed)
    ? (disturbed as { readonly sample: string }[]).filter((entry) =>
        kind.test(entry.sample),
      )
    : [];
}

const total = (values: readonly unknown[]) =>
  values.reduce<number>(
    (sum, value) => sum + (typeof value === "number" ? value : 0),
    0,
  );

const list = (value: unknown): unknown[] =>
  Array.isArray(value) ? (value as unknown[]) : [];

/** An HTTP or WebSocket URL as its HTTP equivalent, or null for any other. */
function httpUrl(url: unknown): URL | null {
  try {
    const parsed = new URL(String(url));
    if (parsed.protocol === "ws:") parsed.protocol = "http:";
    if (parsed.protocol === "wss:") parsed.protocol = "https:";
    return parsed.protocol.startsWith("http") ? parsed : null;
  } catch {
    return null;
  }
}

/**
 * Every engagement clause of the comparisons' judge that a run missed, read
 * as the judge reads them for CALQUE, with its planned counts
 * (`plannedCounts`) in place of the record's and its source's rows in place
 * of the record's: the reference pass's oracle, each judged cold sample's
 * readiness, origins, sync protocol, WebSockets and shared workers, the
 * realtime session's publications, each preparation's rows, the edge's
 * syncEncode, and on a returning visit its stored copy. The edge's protocol
 * and the shaper are `blockFailure`'s. The judge's clauses for other arms are
 * left out: both arms here are calque.
 */
export function engagementMissed(
  directory: string,
  argv: readonly string[],
): string[] {
  const planned = plannedCounts(argv);
  const summary = json(join(directory, "summary.json"));
  const missed: string[] = [];
  const source = field(summary, "result", "rows");
  const rows =
    source !== null && typeof source === "object"
      ? total(Object.values(source))
      : null;
  const tables = list(
    field(sampleRecord(directory, "reference-0"), "oracle", "tables"),
  );
  const referenceRows = total(tables.map((table) => field(table, "pageRows")));
  if (
    rows === null ||
    referenceRows !== rows ||
    !tables.every((table) => field(table, "differenceCount") === 0)
  )
    missed.push(
      `the reference pass's O3 held ${String(referenceRows)} rows, not ${String(rows)}`,
    );
  const cold = Array.from({ length: planned.cold }, (_, n) => ({
    name: `cold-${String(n)}`,
    sample: sampleRecord(directory, `cold-${String(n)}`),
  })).flatMap(({ name, sample }) =>
    sample === null ? [] : [{ name, sample }],
  );
  if (cold.length < planned.cold)
    missed.push(
      `${String(cold.length)} of ${String(planned.cold)} judged cold samples recorded`,
    );
  if (cold.some(({ sample }) => field(sample, "milestones", "readyAt") == null))
    missed.push("a judged sample recorded no coldLoad.readyAt");
  const pageOrigin = field(summary, "result", "candidate", "pageOrigin");
  // The sync server's base URL, a path on the page's origin unless the run
  // took --own-origin; a run recorded before the base names only its origin.
  const base = String(
    field(summary, "result", "candidate", "syncBase") ??
      field(summary, "result", "candidate", "syncOrigin"),
  ).replace(/\/?$/u, "/");
  const isSync = (url: URL) => url.href.startsWith(base);
  for (const { name, sample } of cold) {
    for (const request of list(field(sample, "network", "byRequest"))) {
      const url = httpUrl(field(request, "url"));
      if (url === null) continue;
      if (url.origin !== pageOrigin && !isSync(url)) {
        missed.push(`${name} requested ${url.origin}, outside the edge`);
        break;
      }
      if (
        isSync(url) &&
        field(request, "state") === "finished" &&
        field(request, "protocol") !== "h2"
      ) {
        missed.push(
          `${name}'s sync request went over ${String(field(request, "protocol"))}`,
        );
        break;
      }
    }
    const socket = list(field(sample, "network", "webSockets"))
      .map((entry) => httpUrl(field(entry, "url")))
      .find((url) => url === null || !isSync(url));
    if (socket !== undefined)
      missed.push(
        `${name}'s WebSocket went to ${String(socket?.origin ?? null)}, outside the edge`,
      );
    const workers = field(sample, "sharedWorkers", "failure");
    if (workers) missed.push(`${name}: ${String(workers)}`);
  }
  const publications = field(
    sampleRecord(directory, "realtime-0"),
    "engagement",
    "publications",
  );
  if (typeof publications !== "number" || publications < planned.probes)
    missed.push(
      `the page's publications rose by ${String(publications ?? null)} over the session, under ${String(planned.probes)}`,
    );
  for (let n = 0; n < planned.preparations; n += 1) {
    const preparation = sampleRecord(directory, `prepare-${String(n)}`);
    const counted = total(Object.values(field(preparation, "rows") ?? {}));
    if (counted !== rows)
      missed.push(
        `preparation ${String(n)}'s reader counted ${String(counted)} rows`,
      );
    if (preparation !== null && "first_rows" in preparation) {
      const first = total(
        Object.values(field(preparation, "first_rows") ?? {}),
      );
      if (first !== rows)
        missed.push(
          `preparation ${String(n)}'s reader counted ${String(first)} rows in the first complete set`,
        );
    }
  }
  if (field(summary, "plan", "edge", "syncEncode") === true)
    missed.push("the edge record's syncEncode is true");
  if (planned.returning) {
    const closed = cold.find(
      ({ sample }) => field(sample, "storedRows", "hit") !== true,
    );
    if (closed !== undefined)
      missed.push(`${closed.name} did not open its stored copy`);
  }
  return missed;
}

/** The Docker VM's free KiB under /var/lib/docker and its kernel's count of OOM kills. */
interface VmReading {
  readonly freeKib: number;
  readonly kills: number;
}

/** The Docker VM's readings around a block, and its lowest free KiB during and after it. */
interface VmReadings {
  readonly before: VmReading | null;
  readonly after: VmReading | null;
  readonly lowestFreeKib: number | null;
}

/** A reading from `df -P -k` and `/proc/vmstat`'s oom_kill line, or null. */
export function parseVmReading(text: string): VmReading | null {
  let freeKib: number | null = null;
  let kills: number | null = null;
  for (const line of text.split("\n")) {
    const words = line.trim().split(/\s+/u);
    if (words[0] === "oom_kill") kills = Number(words[1]);
    else if (words.length >= 6) freeKib = Number(words[3]);
  }
  return freeKib !== null &&
    kills !== null &&
    Number.isFinite(freeKib) &&
    Number.isFinite(kills)
    ? { freeKib, kills }
    : null;
}

function vmReading(): Promise<VmReading | null> {
  return new Promise((done) => {
    execFile(
      "colima",
      [
        "ssh",
        "--",
        "sh",
        "-c",
        'df -P -k /var/lib/docker | tail -1; grep "^oom_kill " /proc/vmstat',
      ],
      { encoding: "utf8", timeout: 30_000 },
      (error, stdout) => {
        done(error === null ? parseVmReading(stdout) : null);
      },
    );
  });
}

/** Whether the Docker VM took a block, as the comparisons' judge reads host.tsv, or null. */
export function vmLoss(vm: VmReadings | undefined): string | null {
  if (
    vm === undefined ||
    vm.before === null ||
    vm.after === null ||
    vm.lowestFreeKib === null
  )
    return "the Docker VM's readings are missing";
  if (vm.before.kills !== vm.after.kills)
    return `the Docker VM killed a process for memory (${String(vm.before.kills)} to ${String(vm.after.kills)})`;
  if (vm.lowestFreeKib < LOST_FREE_KIB)
    return `the Docker VM had ${String(vm.lowestFreeKib)} KiB free`;
  return null;
}

/** The realtime session's writer rate, in transactions a second, or null. */
function writerRate(directory: string): number | null {
  const rate = field(
    sampleRecord(directory, "realtime-0"),
    "load",
    "transactionsPerSecond",
  );
  return typeof rate === "number" ? rate : null;
}

/** Why a block is no result for `metric`, or null. */
function armFailure(
  block: Block,
  metric: MetricId,
  argv: readonly string[],
): string | null {
  if (block.run === null) return "no run";
  const failure = blockFailure(block.run) ?? vmLoss(block.vm);
  if (failure !== null) return failure;
  const missed = engagementMissed(block.run, argv);
  if (missed.length > 0) return `engagement: ${missed.join("; ")}`;
  return metric === "M1first" && !readsFirstSet(block.run)
    ? "it read no first complete set"
    : null;
}

/** Why a run's container events cannot clear it, or null. */
function eventsUnread(directory: string): string | null {
  const events = field(json(join(directory, "summary.json")), "dockerEvents");
  return field(events, "recorded") === true
    ? null
    : `its container events went unread (${String(field(events, "failure") ?? "no record")})`;
}

/** Why an M4 run's writer leaves it unread, or null. */
function rateMiss(directory: string, metric: MetricId): string | null {
  const rate = writerRate(directory);
  return metric === "M4" && rate !== null && rate < MIN_TRANSACTIONS_PER_SECOND
    ? `its writer ran ${rate.toFixed(1)} transactions a second, under ${String(MIN_TRANSACTIONS_PER_SECOND)}`
    : null;
}

/**
 * Why a block runs once more after the last, or null: every check held, and
 * another container or a host network change disturbed a sample it reads,
 * its container events went unread, or, for M4, its writer missed the rate.
 */
export function rerunReason(
  block: Block,
  metric: MetricId,
  argv: readonly string[],
): string | null {
  if (block.run === null || armFailure(block, metric, argv) !== null)
    return null;
  const disturbed = disturbances(block.run, metric);
  const changed = networkDisturbances(block.run, metric);
  return (
    eventsUnread(block.run) ??
    (disturbed.length > 0
      ? `another container disturbed ${disturbed.map((entry) => entry.sample).join(", ")}`
      : changed.length > 0
        ? `a network change disturbed ${changed.map((entry) => entry.sample).join(", ")}`
        : rateMiss(block.run, metric))
  );
}

/** Why a block that ran again is no result, or null: read as it ran unless its events went unread or its writer missed the rate. */
function againFailure(directory: string, metric: MetricId): string | null {
  const why = eventsUnread(directory) ?? rateMiss(directory, metric);
  return why === null ? null : `on its run again, ${why}`;
}

/** What a block's read-out says of the containers around its samples. */
function containersLine(directory: string, metric: MetricId): string {
  const events = field(json(join(directory, "summary.json")), "dockerEvents");
  if (field(events, "recorded") !== true)
    return `container events unread (${String(field(events, "failure") ?? "no record")})`;
  const disturbed = disturbances(directory, metric);
  return disturbed.length === 0
    ? `no other container disturbed its samples (${String(field(events, "otherContainerEvents"))} events in the run)`
    : `other containers in its samples: ${disturbed.map((entry) => `${entry.sample} ${entry.events.map((event) => event.action).join(", ")}`).join("; ")}`;
}

/** What a block's read-out says of the host's network changes around its samples, for a metric they can move. */
function networkLine(directory: string, metric: MetricId): string[] {
  if (!NETWORK_BOUND.has(metric)) return [];
  const changes = field(
    json(join(directory, "summary.json")),
    "networkChanges",
  );
  if (field(changes, "recorded") !== true)
    return [
      `network changes unread (${String(field(changes, "failure") ?? "no record")})`,
    ];
  const changed = networkDisturbances(directory, metric);
  return [
    changed.length === 0
      ? `no network change in its samples (${String(field(changes, "changes"))} in the run)`
      : `network changes in its samples: ${changed.map((entry) => entry.sample).join(", ")}`,
  ];
}

// The rule ------------------------------------------------------------------------

function mulberry32(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = state;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const ascending = (values: readonly number[]) =>
  [...values].sort((a, b) => a - b);

export function median(values: readonly number[]): number | null {
  if (values.length === 0) return null;
  const sorted = ascending(values);
  const middle = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 1
    ? (sorted[middle] ?? null)
    : ((sorted[middle - 1] ?? 0) + (sorted[middle] ?? 0)) / 2;
}

/** The nearest rank. */
export function percentile(
  values: readonly number[],
  p: number,
): number | null {
  if (values.length === 0) return null;
  const sorted = ascending(values);
  return sorted[Math.max(0, Math.ceil((p / 100) * sorted.length) - 1)] ?? null;
}

function bootstrapHalfWidth(
  x: readonly number[],
  base: readonly number[],
): number | null {
  const xs = x.filter(Number.isFinite);
  const bs = base.filter(Number.isFinite);
  if (xs.length === 0 || bs.length === 0) return null;
  const random = mulberry32(SEED);
  const resample = (values: readonly number[]) =>
    values.map(() => values[Math.floor(random() * values.length)] ?? 0);
  const differences: number[] = [];
  for (let i = 0; i < RESAMPLES; i += 1) {
    const rx = resample(xs);
    const rb = resample(bs);
    differences.push((median(rx) ?? 0) - (median(rb) ?? 0));
  }
  const sorted = ascending(differences);
  const at = (q: number) =>
    sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))] ?? 0;
  return (at(0.975) - at(0.025)) / 2;
}

export interface Reading {
  readonly d: number | null;
  readonly e: number;
  readonly reading:
    | "slower"
    | "faster"
    | "not distinguishable"
    | "no values"
    | "neither has a number";
}

/**
 * B against A at the median, each arm's samples grouped by block: the
 * comparisons' `compare` with A in CALQUE's place and B in X's.
 */
export function compareBlocks(
  a: readonly (readonly number[])[],
  b: readonly (readonly number[])[],
): Reading {
  const range = (blocks: readonly (readonly number[])[]) => {
    const each = blocks
      .map((values) => median(values))
      .filter(
        (value): value is number => value !== null && Number.isFinite(value),
      );
    return each.length < 2 ? 0 : Math.max(...each) - Math.min(...each);
  };
  const as = a.flat();
  const bs = b.flat();
  const e = Math.max(range(a), range(b), bootstrapHalfWidth(bs, as) ?? 0);
  const mb = median(bs);
  const ma = median(as);
  if (mb === null || ma === null) return { d: null, e, reading: "no values" };
  const d = mb - ma;
  if (!Number.isFinite(d)) {
    if (mb === Infinity && ma === Infinity)
      return { d, e, reading: "neither has a number" };
    return { d, e, reading: mb === Infinity ? "slower" : "faster" };
  }
  return {
    d,
    e,
    reading: -d > e ? "faster" : d > e ? "slower" : "not distinguishable",
  };
}

// The run ---------------------------------------------------------------------------

interface Arm {
  readonly name: "A" | "B";
  readonly worktree: string;
  readonly arguments: readonly string[];
}

export interface Block {
  readonly arm: "A" | "B";
  /** The block, counted from 1, that this one runs again and is read in place of. */
  readonly replaces?: number;
  readonly run: string | null;
  readonly exit: number | null;
  readonly log: string;
  readonly seconds: number;
  readonly loadBefore: readonly number[];
  readonly loadAfter: readonly number[];
  readonly vm?: VmReadings;
}

interface RecordedArm extends Arm {
  readonly image: string;
  /** The block's bench arguments before its candidate, as `blockArguments` made them. */
  readonly bench?: readonly string[];
}

/** What `ab.json` records, and `--judge` reads. */
interface Record_ {
  readonly metric: MetricId;
  readonly samples: number;
  readonly candidate?: string;
  readonly arms: readonly RecordedArm[];
  readonly blocks: readonly Block[];
}

const USAGE =
  'usage: pnpm bench:ab -- --metric <M1|M1first|M2|M3|M4|M5a|M5b> --candidate <module> [--a <worktree>] [--b <worktree>] [--a-args "<bench arguments>"] [--b-args "<bench arguments>"] [--blocks <even n, 2 to 12>] [--samples <n, 1 to 30>] | --judge <ab.json> [--metric <metric>]';

export interface AbOptions {
  readonly metric: MetricId | null;
  readonly judge: string | null;
  /** The candidate module, relative to each worktree. */
  readonly candidate: string | null;
  readonly a: string;
  readonly b: string;
  readonly aArguments: readonly string[];
  readonly bArguments: readonly string[];
  readonly blocks: number;
  readonly samples: number;
}

const words = (text: string) =>
  text.split(/\s+/u).filter((word) => word !== "");

export function parseAbArguments(arguments_: readonly string[]): AbOptions {
  const rest = arguments_[0] === "--" ? arguments_.slice(1) : arguments_;
  const named = new Map<string, string>();
  for (let index = 0; index < rest.length; index += 2) {
    const name = rest[index];
    const value = rest[index + 1];
    if (
      name === undefined ||
      value === undefined ||
      ![
        "--metric",
        "--judge",
        "--candidate",
        "--a",
        "--b",
        "--a-args",
        "--b-args",
        "--blocks",
        "--samples",
      ].includes(name) ||
      named.has(name)
    )
      throw new Error(USAGE);
    named.set(name, value);
  }
  const metric = named.get("--metric") ?? null;
  if (metric !== null && !isMetric(metric)) throw new Error(USAGE);
  const judge = named.get("--judge") ?? null;
  const candidate = named.get("--candidate") ?? null;
  if (metric === null && judge === null) throw new Error(USAGE);
  if (judge === null && candidate === null) throw new Error(USAGE);
  const whole = (name: string, fallback: number, low: number, high: number) => {
    const text = named.get(name);
    if (text === undefined) return fallback;
    const value = /^[0-9]+$/u.test(text) ? Number(text) : Number.NaN;
    if (!Number.isSafeInteger(value) || value < low || value > high)
      throw new Error(
        `${name} takes a whole number from ${String(low)} to ${String(high)}`,
      );
    return value;
  };
  const blocks = whole("--blocks", 4, 2, 12);
  if (blocks % 2 !== 0) throw new Error("--blocks takes an even number");
  const aArguments = words(named.get("--a-args") ?? "");
  const bArguments = words(named.get("--b-args") ?? "");
  for (const owned of ["--candidate", "--judged", "--network", "--smoke"])
    if ([...aArguments, ...bArguments].includes(owned))
      throw new Error(`the A/B sets ${owned} itself`);
  return {
    metric: metric as MetricId | null,
    judge,
    candidate,
    a: resolve(named.get("--a") ?? ROOT),
    b: resolve(named.get("--b") ?? ROOT),
    aArguments,
    bArguments,
    blocks,
    samples: whole("--samples", 4, 1, 30),
  };
}

function takeLock(): () => void {
  const started = Date.now();
  for (;;) {
    try {
      mkdirSync(LOCK);
      break;
    } catch {
      if (Date.now() - started > LOCK_WAIT_MS)
        throw new Error(`${LOCK} stayed held for 2 hours`);
      spawnSync("sleep", ["15"]);
    }
  }
  let held = true;
  const release = () => {
    if (!held) return;
    held = false;
    try {
      rmdirSync(LOCK);
    } catch {
      // Already gone.
    }
  };
  process.on("exit", release);
  // A stop reaches the running bench's whole process group, and the lock goes
  // only once it has exited: a further stop waits for its cleanup too.
  let stopping = false;
  for (const signal of ["SIGINT", "SIGTERM", "SIGHUP"] as const)
    process.on(signal, () => {
      const child = running;
      if (child === null || child.pid === undefined) {
        release();
        process.exit(130);
      }
      if (stopping) {
        say(`${signal}: still waiting for the bench to clean up`);
        return;
      }
      stopping = true;
      say(`${signal}: stopping the running bench before the lock goes`);
      child.once("close", () => {
        release();
        process.exit(130);
      });
      try {
        process.kill(-child.pid, "SIGTERM");
      } catch {
        // Already gone.
      }
    });
  return release;
}

function say(line: string) {
  process.stdout.write(`[bench:ab] ${line}\n`);
}

/** Builds a worktree's calque image once and returns its id. */
function buildImage(worktree: string): string {
  const tag = `calque:ab-${createHash("sha256").update(worktree).digest("hex").slice(0, 12)}`;
  say(
    `building calque's image from ${relative(ROOT, worktree) || "this worktree"} as ${tag}`,
  );
  const built = spawnSync("docker", ["build", "--quiet", "--tag", tag, "."], {
    cwd: worktree,
    stdio: ["ignore", "ignore", "inherit"],
  });
  if (built.status !== 0) throw new Error(`docker build in ${worktree} failed`);
  const id = spawnSync(
    "docker",
    ["image", "inspect", "--format", "{{.Id}}", tag],
    {
      encoding: "utf8",
    },
  ).stdout.trim();
  if (!id.startsWith("sha256:")) throw new Error(`no image id for ${tag}`);
  return id;
}

async function runBlock(
  arm: RecordedArm & { readonly bench: readonly string[] },
  candidate: string,
  log: string,
): Promise<Block> {
  const arguments_ = [
    "bench",
    "--",
    ...arm.bench,
    "--candidate",
    join(arm.worktree, candidate),
  ];
  const before = await vmReading();
  const during: number[] = [];
  const sampler = setInterval(() => {
    void vmReading().then((reading) => {
      if (reading !== null) during.push(reading.freeKib);
    });
  }, VM_EVERY_MS);
  const loadBefore = loadavg();
  const started = Date.now();
  const out = createWriteStream(log);
  out.write(`$ pnpm ${arguments_.join(" ")}\n`);
  const { code, text } = await new Promise<{
    code: number | null;
    text: string;
  }>((done, failed) => {
    const child = spawn("pnpm", arguments_, {
      cwd: arm.worktree,
      env: { ...process.env, COMP_CALQUE_IMAGE: arm.image },
      stdio: ["ignore", "pipe", "pipe"],
      detached: true,
    });
    running = child;
    let kept = "";
    const keep = (chunk: Buffer) => {
      kept += chunk.toString("utf8");
      out.write(chunk);
    };
    child.stdout.on("data", keep);
    child.stderr.on("data", keep);
    child.on("error", failed);
    child.on("close", (exit) => {
      running = null;
      out.end();
      done({ code: exit, text: kept });
    });
  }).finally(() => {
    clearInterval(sampler);
  });
  const seconds = (Date.now() - started) / 1000;
  const loadAfter = loadavg();
  const after = await vmReading();
  const id = /^\[bench\] run (\S+)/mu.exec(text)?.[1] ?? null;
  return {
    arm: arm.name,
    run: id === null ? null : join(arm.worktree, "target/bench", id),
    exit: code,
    log,
    seconds,
    loadBefore,
    loadAfter,
    vm: {
      before,
      after,
      lowestFreeKib: after === null ? null : Math.min(after.freeKib, ...during),
    },
  };
}

const format = (value: number | null | undefined) =>
  value === null || value === undefined
    ? "-"
    : value === Infinity
      ? "+inf"
      : value.toFixed(1);

/** The read-out of a finished A/B: every block, each arm, and the reading. */
export function judgeAb(
  record: Record_,
  metric: MetricId = record.metric,
): string {
  const lines: string[] = [];
  const line = (text = "") => lines.push(text);
  line(
    `bench:ab ${METRICS[metric].title}, ${String(record.blocks.length)} blocks of ${String(record.samples)}`,
  );
  const argvOf = new Map(
    record.arms.map((arm) => [
      arm.name,
      arm.bench ?? blockArguments(record.metric, record.samples, arm.arguments),
    ]),
  );
  for (const arm of record.arms)
    line(
      `${arm.name}: ${arm.worktree} (image ${arm.image.slice(7, 19)}) runs ${(argvOf.get(arm.name) ?? []).join(" ")}${record.candidate === undefined ? "" : ` --candidate ${record.candidate}`}`,
    );
  line(
    "Directional, same host: this says whether B differs from A on this metric on this host. It is not a comparison's verdict and says nothing of any other system.",
  );
  line();
  const perArm = <T>(make: () => T) =>
    new Map<string, T>([
      ["A", make()],
      ["B", make()],
    ]);
  const blocked = perArm<string[]>(() => []);
  const byArm = perArm<number[][]>(() => []);
  const rates = perArm<number[]>(() => []);
  const invalids = new Map<string, number>();
  const topologies = perArm<Set<string>>(() => new Set());
  const rerunAs = new Map(
    record.blocks.flatMap((block, index) =>
      block.replaces === undefined ? [] : [[block.replaces, index + 1]],
    ),
  );
  record.blocks.forEach((block, index) => {
    const n = index + 1;
    const argv = argvOf.get(block.arm) ?? [];
    const head = `block ${String(n)} ${block.arm}${block.replaces === undefined ? "" : ` (block ${String(block.replaces)} again)`} ${(block.seconds / 60).toFixed(1)} min, load ${block.loadBefore.map((l) => l.toFixed(1)).join(" ")} to ${block.loadAfter.map((l) => l.toFixed(1)).join(" ")}`;
    const again = rerunAs.get(n);
    if (again !== undefined && block.run !== null) {
      line(
        `${head}: ${block.run.split("/").pop() ?? ""} ${rerunReason(block, metric, argv) ?? "ran again"}; read as block ${String(again)}`,
      );
      line(`   ${containersLine(block.run, metric)}`);
      for (const text of networkLine(block.run, metric)) line(`   ${text}`);
      return;
    }
    if (block.run === null || !existsSync(block.run)) {
      blocked.get(block.arm)?.push(`block ${String(n)} has no run`);
      line(`${head}: no run (exit ${String(block.exit)}, log ${block.log})`);
      return;
    }
    const pending = rerunReason(block, metric, argv);
    const failure =
      armFailure(block, metric, argv) ??
      (block.replaces === undefined
        ? pending === null
          ? null
          : `${pending}, and it has not run again`
        : againFailure(block.run, metric));
    if (failure !== null)
      blocked.get(block.arm)?.push(`block ${String(n)}: ${failure}`);
    const samples = metricSamples(block.run, metric, record.samples);
    const values = samples.map((sample) => sample.value);
    byArm.get(block.arm)?.push(values);
    topologies.get(block.arm)?.add(topology(block.run));
    const rate = writerRate(block.run);
    if (rate !== null) rates.get(block.arm)?.push(rate);
    const notPass = samples.filter(
      (sample) => sample.verdict !== "PASS",
    ).length;
    const invalid = samples.filter(instrumentInvalid).length;
    invalids.set(block.arm, (invalids.get(block.arm) ?? 0) + invalid);
    line(
      `${head}: ${block.run.split("/").pop() ?? ""} exit ${String(block.exit)} checks ${failure ?? "held"}; n ${String(values.length)} not PASS ${String(notPass)} median ${format(median(values))}${metric === "M4" ? `; writer ${format(rate)} tx/s` : ""}`,
    );
    line(`   ${containersLine(block.run, metric)}`);
    for (const text of networkLine(block.run, metric)) line(`   ${text}`);
  });
  line();
  if (metric === "M4") {
    const mean = (arm: string) => {
      const each = rates.get(arm) ?? [];
      return each.length === 0
        ? null
        : each.reduce((sum, rate) => sum + rate, 0) / each.length;
    };
    const a = mean("A");
    const b = mean("B");
    if (a !== null && b !== null && b < RATE_SHARE * a)
      blocked
        .get("B")
        ?.push(
          `its mean writer rate ${format(b)} tx/s is under ${String(RATE_SHARE)} of A's ${format(a)}`,
        );
  }
  for (const arm of ["A", "B"]) {
    const values = (byArm.get(arm) ?? []).flat();
    const invalid = invalids.get(arm) ?? 0;
    if (invalid > Math.floor(values.length / 10))
      blocked
        .get(arm)
        ?.push(`${String(invalid)} samples INVALID_RUN for the instrument`);
    const reasons = blocked.get(arm) ?? [];
    line(
      `${arm} n ${String(values.length)} median ${format(median(values))} p95 ${format(percentile(values, 95))}${reasons.length > 0 ? `  NOT A RESULT (${reasons.join("; ")})` : ""}`,
    );
  }
  if (
    (blocked.get("A") ?? []).length > 0 ||
    (blocked.get("B") ?? []).length > 0
  ) {
    line("B against A: no reading, an arm has no result");
    return `${lines.join("\n")}\n`;
  }
  // Calque under the page's origin paints a shaped first visit about 119 ms
  // sooner than on its own. Arms that differ there without asking to would
  // credit that to the build.
  const servedAt = (arm: string) =>
    [...(topologies.get(arm) ?? [])].join(" and ");
  const asked = (arm: "A" | "B") =>
    (argvOf.get(arm) ?? [])
      .filter((argument) => TOPOLOGY_ARGUMENTS.includes(argument))
      .sort()
      .join(" ");
  if (
    new Set([...(topologies.get("A") ?? []), ...(topologies.get("B") ?? [])])
      .size > 1
  ) {
    const places = `(A: ${servedAt("A")}, B: ${servedAt("B")})`;
    if (asked("A") === asked("B")) {
      line(
        `B against A: no reading, the arms served the sync server at different places their arguments do not ask for ${places}`,
      );
      return `${lines.join("\n")}\n`;
    }
    line(
      `The arms served the sync server at different places, as their arguments ask ${places}.`,
    );
  }
  const reading = compareBlocks(byArm.get("A") ?? [], byArm.get("B") ?? []);
  line(
    `B against A at the median: d ${format(reading.d)}  e ${format(reading.e)}  B is ${reading.reading} on this host`,
  );
  return `${lines.join("\n")}\n`;
}

async function main() {
  const options = parseAbArguments(process.argv.slice(2));
  if (options.judge !== null) {
    const record = JSON.parse(readFileSync(options.judge, "utf8")) as Record_;
    process.stdout.write(judgeAb(record, options.metric ?? record.metric));
    return;
  }
  const { metric, candidate } = options;
  if (metric === null || candidate === null) throw new Error(USAGE);
  for (const worktree of [options.a, options.b])
    if (!existsSync(join(worktree, candidate)))
      throw new Error(`${worktree} has no ${candidate}`);
  if ((await vmReading()) === null)
    throw new Error(
      "colima ssh gave no reading of the Docker VM's free disk and OOM kills, which every block needs",
    );
  const id = new Date().toISOString().replace(/[:.]/gu, "-");
  const directory = join(ROOT, "target/bench-ab", `${id}-${metric}`);
  mkdirSync(directory, { recursive: true });
  say(`waiting for ${LOCK}`);
  const release = takeLock();
  say(`holding ${LOCK}; writing to ${relative(ROOT, directory)}`);
  try {
    const images = new Map<string, string>();
    const image = (worktree: string) => {
      const known = images.get(worktree);
      if (known !== undefined) return known;
      const built = buildImage(worktree);
      images.set(worktree, built);
      return built;
    };
    const arms = [
      {
        name: "A" as const,
        worktree: options.a,
        arguments: options.aArguments,
      },
      {
        name: "B" as const,
        worktree: options.b,
        arguments: options.bArguments,
      },
    ].map((arm) => ({
      ...arm,
      image: image(arm.worktree),
      bench: blockArguments(metric, options.samples, arm.arguments),
    }));
    const blocks: Block[] = [];
    const record = (): Record_ => ({
      metric,
      samples: options.samples,
      candidate,
      arms,
      blocks,
    });
    const take = async (arm: (typeof arms)[number], replaces?: number) => {
      const n = blocks.length + 1;
      const block = await runBlock(
        arm,
        candidate,
        join(directory, `block-${String(n)}-${arm.name}.log`),
      );
      blocks.push(replaces === undefined ? block : { ...block, replaces });
      writeFileSync(
        join(directory, "ab.json"),
        `${JSON.stringify(record(), null, 1)}\n`,
      );
      say(
        `block ${String(n)}: ${block.run ?? "no run"} exit ${String(block.exit)} in ${(block.seconds / 60).toFixed(1)} min`,
      );
    };
    for (let k = 0; k < options.blocks; k += 1) {
      const arm = arms.find((candidate) => candidate.name === armOf(k));
      if (arm === undefined) throw new Error("no arm");
      say(`block ${String(k + 1)} of ${String(options.blocks)}: ${arm.name}`);
      await take(arm);
    }
    for (let k = 0; k < options.blocks; k += 1) {
      const block = blocks[k];
      const arm = arms.find((candidate) => candidate.name === block?.arm);
      if (block === undefined || arm === undefined) continue;
      const reason = rerunReason(block, metric, arm.bench);
      if (reason === null) continue;
      say(
        `block ${String(k + 1)}: ${reason}; running ${arm.name} once more as block ${String(blocks.length + 1)}`,
      );
      await take(arm, k + 1);
    }
    const text = judgeAb(record());
    writeFileSync(join(directory, "judge.txt"), text);
    process.stdout.write(text);
  } finally {
    release();
  }
}

if (
  process.argv[1] !== undefined &&
  resolve(process.argv[1]) === fileURLToPath(import.meta.url)
)
  await main();
