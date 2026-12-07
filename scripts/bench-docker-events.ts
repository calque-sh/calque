/**
 * The Docker VM's container events while a run lasts, and the judged samples
 * another container's start, stop or death disturbed.
 */
import { spawn, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
  appendFileSync,
  existsSync,
  readdirSync,
  readFileSync,
  writeFileSync,
} from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";

export const DOCKER_EVENTS_FILE = "docker-events.jsonl";

/** A container's life; the file records no health check and no exec. */
const RECORDED = [
  "create",
  "start",
  "restart",
  "stop",
  "kill",
  "die",
  "oom",
  "destroy",
  "pause",
  "unpause",
];

/** What another container does that disturbs a sample. */
const DISTURBING: ReadonlySet<string> = new Set([
  "start",
  "restart",
  "stop",
  "kill",
  "die",
  "oom",
]);

/**
 * How long before a sample's window an event still disturbs it: a container
 * started just before a sample is still starting up during it.
 */
export const DISTURBANCE_LEAD_MS = 60_000;

/** How long the stream outlives a run that never stops it. */
const STREAM_LIMIT_S = 24 * 60 * 60;

const OWN_NAME = /^(?:calque-bench|comp\d{3}-)/u;
const OWN_LABEL = "calque.bench";

export interface DockerEvent {
  /** On this host's clock. */
  readonly atMs: number;
  readonly action: string;
  /**
   * The bench's own container by name, another's as `other` and a hash of
   * its id: a record never holds another project's names, images or labels.
   */
  readonly container: string;
  readonly own: boolean;
}

/** One line of `docker events --format '{{json .}}'`, or null. */
export function dockerEvent(
  line: string,
  offsetMs: number,
): DockerEvent | null {
  const value = parsed<unknown>(line);
  if (typeof value !== "object" || value === null) return null;
  const event = value as {
    readonly Action?: unknown;
    readonly timeNano?: unknown;
    readonly Actor?: {
      readonly ID?: unknown;
      readonly Attributes?: Record<string, unknown>;
    };
  };
  if (typeof event.Action !== "string" || typeof event.timeNano !== "number")
    return null;
  const attributes = event.Actor?.Attributes ?? {};
  const name = typeof attributes["name"] === "string" ? attributes["name"] : "";
  const own = OWN_NAME.test(name) || attributes[OWN_LABEL] === "true";
  const id = typeof event.Actor?.ID === "string" ? event.Actor.ID : "";
  return {
    atMs: Math.round(event.timeNano / 1e6 - offsetMs),
    action: event.Action.split(":")[0] ?? event.Action,
    container: own
      ? name
      : `other ${createHash("sha256").update(id).digest("hex").slice(0, 12)}`,
    own,
  };
}

/** The Docker VM's clock less this host's, or null when docker cannot say. */
function daemonOffsetMs(): number | null {
  const before = Date.now();
  const result = spawnSync(
    "docker",
    ["info", "--format", "{{json .SystemTime}}"],
    { encoding: "utf8", timeout: 30_000 },
  );
  const after = Date.now();
  if (result.status !== 0) return null;
  try {
    const daemon = Date.parse(JSON.parse(result.stdout) as string);
    return Number.isFinite(daemon)
      ? Math.round(daemon - (before + after) / 2)
      : null;
  } catch {
    return null;
  }
}

export interface StreamReading {
  readonly recorded: boolean;
  readonly failure: string | null;
  readonly clockOffsetMs: number | null;
}

/**
 * Appends every container's lifecycle event to the run's
 * `docker-events.jsonl` from `DISTURBANCE_LEAD_MS` before `startMs` (as far
 * back as the daemon still holds them) until `stop`.
 */
export function watchDockerEvents(
  directory: string,
  startMs: number,
): { readonly stop: () => Promise<StreamReading> } {
  const path = join(directory, DOCKER_EVENTS_FILE);
  writeFileSync(path, "");
  const clockOffsetMs = daemonOffsetMs();
  const since = Math.floor(
    (startMs + (clockOffsetMs ?? 0) - DISTURBANCE_LEAD_MS) / 1000,
  );
  const child = spawn(
    "docker",
    [
      "events",
      "--since",
      String(since),
      "--until",
      String(since + STREAM_LIMIT_S),
      "--format",
      "{{json .}}",
      "--filter",
      "type=container",
      ...RECORDED.flatMap((action) => ["--filter", `event=${action}`]),
    ],
    { stdio: ["ignore", "pipe", "pipe"] },
  );
  let failure: string | null = null;
  let stopping = false;
  let errors = "";
  child.stderr.on("data", (chunk: Buffer) => {
    errors += chunk.toString("utf8");
  });
  const lines = createInterface({ input: child.stdout });
  lines.on("line", (line) => {
    const event = dockerEvent(line, clockOffsetMs ?? 0);
    if (event !== null) appendFileSync(path, `${JSON.stringify(event)}\n`);
  });
  const orphaned = () => child.kill("SIGKILL");
  process.once("exit", orphaned);
  const read = new Promise<void>((done) => lines.once("close", done));
  const closed = new Promise<void>((done) => {
    child.once("error", (error) => {
      failure = `docker events could not run: ${error.message}`;
      done();
    });
    child.once("close", (code, signal) => {
      if (!stopping)
        failure ??= `docker events ended during the run (${signal ?? `exit ${String(code)}`}): ${errors.trim()}`;
      done();
    });
  });
  return {
    stop: async () => {
      stopping = true;
      process.removeListener("exit", orphaned);
      if (child.exitCode === null && child.signalCode === null) {
        child.kill("SIGTERM");
        const killed = setTimeout(() => child.kill("SIGKILL"), 5_000);
        await closed;
        clearTimeout(killed);
      }
      await Promise.race([read, closed]);
      return { recorded: failure === null, failure, clockOffsetMs };
    },
  };
}

export interface DisturbedSample {
  readonly sample: string;
  readonly events: readonly Omit<DockerEvent, "own">[];
}

export interface WrittenRecord {
  readonly name: string;
  readonly writtenAtMs: number;
  /** Set by a preparation and the realtime session. */
  readonly startedAtMs?: number;
  readonly warmup: boolean;
  /** A probe's commit to its paint on this host's clock, when its session's clock says. */
  readonly spanMs?: readonly [number, number];
}

export interface JudgedWindow {
  readonly sample: string;
  readonly opens: number;
  readonly closes: number;
  /** A probe's own commit to paint, inside the session's window. */
  readonly spanMs?: readonly [number, number];
}

/**
 * Each judged sample (a preparation, a visit, a probe that is not a warm-up)
 * and its window: from when the sample started, or when the run's previous
 * record was written when the record does not say, until its own record was
 * written. A probe's record is written once its realtime session ends, so
 * each probe takes the session's window.
 */
export function judgedWindows(
  records: readonly WrittenRecord[],
  startMs: number,
): JudgedWindow[] {
  const isProbe = (name: string) => /^probe-\d+$/u.test(name);
  const ordered = [...records].sort((a, b) => a.writtenAtMs - b.writtenAtMs);
  const windows = new Map<string, readonly [number, number]>();
  let from = startMs;
  for (const record of ordered.filter((record) => !isProbe(record.name))) {
    windows.set(record.name, [record.startedAtMs ?? from, record.writtenAtMs]);
    from = record.writtenAtMs;
  }
  const session = windows.get("realtime-0");
  return ordered.flatMap((record) => {
    const probe = isProbe(record.name);
    if (!(probe ? !record.warmup : /^(?:prepare|cold)-\d+$/u.test(record.name)))
      return [];
    const window = probe ? session : windows.get(record.name);
    if (window === undefined) return [];
    const [opens, closes] = window;
    return [
      {
        sample: record.name,
        opens,
        closes,
        ...(probe && record.spanMs !== undefined
          ? { spanMs: record.spanMs }
          : {}),
      },
    ];
  });
}

/**
 * Each judged sample with another container's disturbing events in its
 * window or the `DISTURBANCE_LEAD_MS` before it.
 */
export function disturbedSamples(
  records: readonly WrittenRecord[],
  events: readonly DockerEvent[],
  startMs: number,
): DisturbedSample[] {
  const foreign = disturbing(events);
  return judgedWindows(records, startMs).flatMap(
    ({ sample, opens, closes }) => {
      const inside = foreign
        .filter(
          (event) =>
            event.atMs >= opens - DISTURBANCE_LEAD_MS && event.atMs <= closes,
        )
        .map(({ atMs, action, container }) => ({ atMs, action, container }));
      return inside.length === 0 ? [] : [{ sample, events: inside }];
    },
  );
}

function disturbing(events: readonly DockerEvent[]): DockerEvent[] {
  return events.filter((event) => !event.own && DISTURBING.has(event.action));
}

export function parsed<T>(text: string): T | null {
  try {
    return JSON.parse(text) as T;
  } catch {
    return null;
  }
}

/** What summary.json records of the run's container events; never throws. */
export function dockerEventsSummary(
  directory: string,
  startMs: number,
  stream: StreamReading | null,
): object {
  try {
    return readSummary(directory, startMs, stream);
  } catch (error) {
    return {
      file: DOCKER_EVENTS_FILE,
      recorded: false,
      failure: `the events could not be read: ${String(error)}`,
    };
  }
}

function readSummary(
  directory: string,
  startMs: number,
  stream: StreamReading | null,
): object {
  const path = join(directory, DOCKER_EVENTS_FILE);
  const events = existsSync(path)
    ? readFileSync(path, "utf8")
        .split("\n")
        .flatMap((line) => parsed<DockerEvent>(line) ?? [])
    : [];
  const records = readRecords(directory);
  return {
    file: DOCKER_EVENTS_FILE,
    recorded: stream?.recorded ?? false,
    failure: stream === null ? "the stream never started" : stream.failure,
    clockOffsetMs: stream?.clockOffsetMs ?? null,
    leadMs: DISTURBANCE_LEAD_MS,
    otherContainerEvents: disturbing(events).length,
    disturbed: disturbedSamples(records, events, startMs),
  };
}

interface SampleFile {
  readonly writtenAtMs?: unknown;
  readonly startedAtMs?: unknown;
  readonly warmup?: unknown;
  readonly tBeforeMs?: unknown;
  readonly judgement?: { readonly matchMs?: unknown } | null;
  readonly clock?: { readonly monotonicMinusEpochSeconds?: unknown } | null;
}

/**
 * The run's sample records, each with when it was written. A probe whose
 * session's record says how its monotonic clock stands to this host's also
 * carries its commit to its paint on this host's clock.
 */
export function readRecords(directory: string): WrittenRecord[] {
  const samples = join(directory, "samples");
  if (!existsSync(samples)) return [];
  const files = readdirSync(samples)
    .filter((file) => file.endsWith(".json"))
    .flatMap((file) => {
      const record = parsed<SampleFile>(
        readFileSync(join(samples, file), "utf8"),
      );
      return typeof record?.writtenAtMs === "number"
        ? [{ name: file.slice(0, -".json".length), record }]
        : [];
    });
  const offset = files.find(({ name }) => name === "realtime-0")?.record.clock
    ?.monotonicMinusEpochSeconds;
  return files.map(({ name, record }) => {
    const commit = record.tBeforeMs;
    const paint = record.judgement?.matchMs;
    return {
      name,
      writtenAtMs: record.writtenAtMs as number,
      ...(typeof record.startedAtMs === "number"
        ? { startedAtMs: record.startedAtMs }
        : {}),
      warmup: record.warmup === true,
      ...(typeof offset === "number" &&
      typeof commit === "number" &&
      typeof paint === "number"
        ? {
            spanMs: [commit - offset * 1000, paint - offset * 1000] as const,
          }
        : {}),
    };
  });
}
