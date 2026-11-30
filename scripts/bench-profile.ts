/// <reference lib="dom" />
import {
  cpSync,
  existsSync,
  readdirSync,
  readFileSync,
  writeFileSync,
} from "node:fs";
import { basename, join } from "node:path";
import {
  originalPositionFor,
  sourceContentFor,
  TraceMap,
} from "@jridgewell/trace-mapping";
import type { Run } from "./bench-context.ts";
import { mapEpochSecondsToMonotonicMilliseconds } from "./bench-frames.ts";
import { PAGE_ROOT } from "./bench-page-server.ts";
import { withoutHostPaths } from "./bench-record.ts";
import { traceEventTexts } from "./bench-results.ts";
import type { Session } from "./bench-session.ts";

export const PROFILE_TRACE_CATEGORIES = [
  "devtools.timeline",
  "v8",
  "toplevel",
  "blink.user_timing",
  "disabled-by-default-v8.cpu_profiler",
];

export const PROFILED_PROBES = 10;

const SYNC_MARK = "calque-profile-sync";

// A longer gap between two samples is the sampler pausing.
const SAMPLE_CAP_US = 2_000;

const TOP = 15;

export async function startProfile(session: Session): Promise<void> {
  await session.browser.startTracing(session.page, {
    categories: PROFILE_TRACE_CATEGORIES,
  });
}

export async function stopProfile(
  run: Pick<Run, "directory" | "candidate">,
  session: Session,
): Promise<void> {
  const markedAt = await session.page.evaluate(
    (name: string) => performance.timeOrigin + performance.mark(name).startTime,
    SYNC_MARK,
  );
  const trace = await session.browser.stopTracing();
  const offset = session.network.monotonicMinusEpochSeconds;
  const samples = join(run.directory, "samples");
  writeFileSync(
    join(samples, "realtime.trace.json"),
    withoutHostPaths(trace.toString("utf8")),
  );
  writeFileSync(
    join(samples, "realtime.trace-sync.json"),
    `${JSON.stringify({
      mark: SYNC_MARK,
      frameClockMs:
        offset === null
          ? null
          : mapEpochSecondsToMonotonicMilliseconds(markedAt / 1_000, offset),
    })}\n`,
  );
  const assets = join(run.candidate?.pageRoot ?? PAGE_ROOT, "assets");
  if (existsSync(assets))
    cpSync(assets, join(samples, "maps"), {
      recursive: true,
      filter: (path) => path === assets || path.endsWith(".map"),
    });
}

interface CallFrame {
  readonly functionName: string;
  readonly url: string;
  readonly lineNumber: number;
  readonly columnNumber: number;
}

interface ProfileNode {
  readonly frame: CallFrame;
  readonly parent: number | null;
}

export interface ThreadProfile {
  readonly tid: number;
  readonly thread: string;
  readonly nodes: ReadonlyMap<number, ProfileNode>;
  readonly samples: readonly (readonly [atUs: number, leaf: number])[];
}

interface Span {
  readonly ts: number;
  readonly end: number;
}

interface Flow {
  sent?: { readonly tid: number; readonly ts: number };
  handled?: { readonly tid: number; readonly ts: number };
}

export interface ProfileTrace {
  readonly markUs: number;
  readonly mainTid: number;
  readonly workerTid: number | null;
  readonly profiles: readonly ThreadProfile[];
  readonly tasks: ReadonlyMap<number, readonly Span[]>;
  readonly received: readonly number[];
  readonly flows: ReadonlyMap<string, Flow>;
  readonly paints: readonly Span[];
}

const READ_EVENT =
  /"name":"(?:thread_name|Profile|ProfileChunk|calque-profile-sync|ThreadControllerImpl::RunTask|ResourceReceivedData|SchedulePostMessage|Paint)"/u;

const ENGINE_WORKER_SCRIPT = "columnar-browser-worker-entry.js";

interface RawEvent {
  readonly name: string;
  readonly ph?: string;
  readonly pid: number;
  readonly tid: number;
  readonly ts: number;
  readonly dur?: number;
  readonly id?: string | number;
  readonly args?: {
    readonly name?: string;
    readonly data?: {
      readonly startTime?: number;
      readonly timeDeltas?: readonly number[];
      readonly cpuProfile?: {
        readonly nodes?: readonly {
          readonly id: number;
          readonly parent?: number;
          readonly callFrame: Partial<CallFrame>;
        }[];
        readonly samples?: readonly number[];
      };
    };
  };
}

export function readProfileTrace(texts: Iterable<string>): ProfileTrace {
  const events: RawEvent[] = [];
  for (const text of texts)
    if (READ_EVENT.test(text)) events.push(JSON.parse(text) as RawEvent);
  const mark = events.find((event) => event.name === SYNC_MARK);
  if (mark === undefined) throw new Error(`the trace holds no ${SYNC_MARK}`);
  const page = events.filter((event) => event.pid === mark.pid);
  const threads = new Map<number, string>();
  const started = new Map<
    string,
    {
      tid: number;
      at: number;
      nodes: Map<number, ProfileNode>;
      samples: [number, number][];
    }
  >();
  const tasks = new Map<number, Span[]>();
  const received: number[] = [];
  const flows = new Map<string, Flow>();
  const paints: Span[] = [];
  for (const event of page) {
    const span = { ts: event.ts, end: event.ts + (event.dur ?? 0) };
    if (event.name === "thread_name" && event.args?.name !== undefined)
      threads.set(event.tid, event.args.name);
    else if (event.name === "Profile" && event.id !== undefined)
      started.set(String(event.id), {
        tid: event.tid,
        at: event.args?.data?.startTime ?? event.ts,
        nodes: new Map(),
        samples: [],
      });
    else if (
      event.name === "ThreadControllerImpl::RunTask" &&
      event.ph === "X"
    ) {
      const spans = tasks.get(event.tid) ?? [];
      spans.push(span);
      tasks.set(event.tid, spans);
    } else if (event.name === "ResourceReceivedData" && event.tid === mark.tid)
      received.push(event.ts);
    else if (
      event.name === "Paint" &&
      event.ph === "X" &&
      event.tid === mark.tid
    )
      paints.push(span);
    else if (
      event.name === "SchedulePostMessage" &&
      (event.ph === "s" || event.ph === "f") &&
      event.id !== undefined
    ) {
      const flow = flows.get(String(event.id)) ?? {};
      flow[event.ph === "s" ? "sent" : "handled"] = {
        tid: event.tid,
        ts: event.ts,
      };
      flows.set(String(event.id), flow);
    }
  }
  for (const event of page) {
    if (event.name !== "ProfileChunk" || event.id === undefined) continue;
    const profile = started.get(String(event.id));
    const data = event.args?.data;
    if (profile === undefined || data === undefined) continue;
    for (const node of data.cpuProfile?.nodes ?? [])
      profile.nodes.set(node.id, {
        frame: {
          functionName: node.callFrame.functionName ?? "",
          url: node.callFrame.url ?? "",
          lineNumber: node.callFrame.lineNumber ?? -1,
          columnNumber: node.callFrame.columnNumber ?? -1,
        },
        parent: node.parent ?? null,
      });
    const deltas = data.timeDeltas ?? [];
    for (const [index, leaf] of (data.cpuProfile?.samples ?? []).entries()) {
      profile.at += deltas[index] ?? 0;
      profile.samples.push([profile.at, leaf]);
    }
  }
  const byTime = (left: Span, right: Span) => left.ts - right.ts;
  for (const spans of tasks.values()) spans.sort(byTime);
  const profiles = [...started.values()]
    .filter((profile) => profile.samples.length > 0)
    .map((profile) => {
      profile.samples.sort((left, right) => left[0] - right[0]);
      const script = mainScript(profile);
      return {
        tid: profile.tid,
        script,
        thread: `${threads.get(profile.tid) ?? `thread ${String(profile.tid)}`} (${script ?? "no script"})`,
        nodes: profile.nodes,
        samples: profile.samples,
      };
    });
  return {
    markUs: mark.ts,
    mainTid: mark.tid,
    workerTid:
      profiles.find((profile) => profile.script === ENGINE_WORKER_SCRIPT)
        ?.tid ?? null,
    profiles,
    tasks,
    received: received.sort((left, right) => left - right),
    flows,
    paints: paints.sort(byTime),
  };
}

function mainScript(profile: {
  readonly nodes: ReadonlyMap<number, ProfileNode>;
  readonly samples: readonly (readonly [number, number])[];
}): string | null {
  const counts = new Map<string, number>();
  for (const [, leaf] of profile.samples) {
    const url = profile.nodes.get(leaf)?.frame.url ?? "";
    if (url !== "") counts.set(url, (counts.get(url) ?? 0) + 1);
  }
  const [url] = [...counts].sort((left, right) => right[1] - left[1])[0] ?? [];
  return url === undefined ? null : scriptName(url);
}

function scriptName(url: string): string {
  const last = url.split("?")[0]?.split("/").at(-1) ?? url;
  return last.replace(/-[\w-]{8}(\.js)$/u, "$1");
}

export type Place = (frame: CallFrame) => string;

export interface Usage {
  readonly spanMs: number;
  readonly busyMs: number;
  readonly gcMs: number;
  readonly programMs: number;
  readonly self: readonly (readonly [string, number])[];
  readonly total: readonly (readonly [string, number])[];
  readonly files: readonly (readonly [string, number])[];
}

const SPECIAL = new Set([
  "(idle)",
  "(program)",
  "(garbage collector)",
  "(root)",
]);

export function usage(
  profile: ThreadProfile,
  fromUs: number,
  toUs: number,
  place: Place,
): Usage {
  let busy = 0;
  let gc = 0;
  let program = 0;
  const self = new Map<string, number>();
  const total = new Map<string, number>();
  const files = new Map<string, number>();
  const add = (map: Map<string, number>, key: string, us: number) =>
    map.set(key, (map.get(key) ?? 0) + us);
  const { samples, nodes } = profile;
  for (const [index, [at, leaf]] of samples.entries()) {
    if (at < fromUs || at >= toUs) continue;
    const next = samples[index + 1]?.[0] ?? at;
    const us = Math.min(Math.min(next, toUs) - at, SAMPLE_CAP_US);
    const node = nodes.get(leaf);
    const name = node?.frame.functionName ?? "(root)";
    if (name === "(idle)") continue;
    busy += us;
    if (name === "(garbage collector)") gc += us;
    if (name === "(program)") program += us;
    if (node === undefined || SPECIAL.has(name)) continue;
    const leafPlace = place(node.frame);
    add(self, leafPlace, us);
    add(files, leafPlace.split(":")[0] ?? leafPlace, us);
    const seen = new Set<string>();
    for (
      let frame: ProfileNode | undefined = node;
      frame !== undefined;
      frame = frame.parent === null ? undefined : nodes.get(frame.parent)
    ) {
      if (SPECIAL.has(frame.frame.functionName)) continue;
      const key = place(frame.frame);
      if (seen.has(key)) continue;
      seen.add(key);
      add(total, key, us);
    }
  }
  const ranked = (map: Map<string, number>) =>
    [...map]
      .map(([key, us]) => [key, us / 1_000] as const)
      .sort((left, right) => right[1] - left[1])
      .slice(0, TOP);
  return {
    spanMs: (toUs - fromUs) / 1_000,
    busyMs: busy / 1_000,
    gcMs: gc / 1_000,
    programMs: program / 1_000,
    self: ranked(self),
    total: ranked(total),
    files: ranked(files),
  };
}

export function sourceMapPlace(directory: string | null): Place {
  const maps = new Map<string, TraceMap>();
  if (directory !== null && existsSync(directory))
    for (const name of readdirSync(directory))
      if (name.endsWith(".js.map"))
        maps.set(
          name.slice(0, -".map".length),
          new TraceMap(readFileSync(join(directory, name), "utf8")),
        );
  const cache = new Map<string, string>();
  return (frame) => {
    const key = `${frame.url}:${String(frame.lineNumber)}:${String(frame.columnNumber)}:${frame.functionName}`;
    const known = cache.get(key);
    if (known !== undefined) return known;
    const named =
      frame.functionName === "" ? "(anonymous)" : frame.functionName;
    const map = maps.get(basename(frame.url.split("?")[0] ?? ""));
    const position =
      map === undefined || frame.lineNumber < 0
        ? null
        : originalPositionFor(map, {
            line: frame.lineNumber + 1,
            column: Math.max(0, frame.columnNumber),
          });
    let placed: string;
    if (map === undefined || position?.source == null)
      placed =
        frame.url === ""
          ? `(native) ${named}`
          : `${scriptName(frame.url)}:${String(frame.lineNumber + 1)} ${named}`;
    else {
      const line =
        sourceContentFor(map, position.source)
          ?.split("\n")
          [position.line - 1]?.trim()
          .slice(0, 72) ?? named;
      placed = `${sourcePath(position.source)}:${String(position.line)} ${line}`;
    }
    cache.set(key, placed);
    return placed;
  };
}

function sourcePath(source: string): string {
  const modules = source.lastIndexOf("node_modules/");
  if (modules !== -1) return source.slice(modules + "node_modules/".length);
  return source.replace(/^(?:\.\.\/)+/u, "");
}

export interface ProbeRecord {
  readonly k: number;
  readonly warmup: boolean;
  readonly tBeforeMs: number;
  readonly split?: { readonly leftMs: number | null } | null;
  readonly judgement: { readonly matchMs: number | null } | null;
  readonly publications:
    | readonly {
        readonly atMs: number;
        readonly changedCollections: readonly string[];
      }[]
    | null;
}

export interface ProbeChain {
  readonly k: number;
  readonly leftMs: number | null;
  readonly arrivedMs: number | null;
  readonly postedMs: number | null;
  readonly startedMs: number | null;
  readonly answeredMs: number | null;
  readonly publishedMs: number;
  readonly paintedMs: number | null;
  readonly frameMs: number;
  readonly worker: Usage | null;
  readonly main: Usage | null;
}

function lastAtOrBefore<T>(
  items: readonly T[],
  at: number,
  time: (item: T) => number,
): T | undefined {
  let found: T | undefined;
  for (const item of items) {
    if (time(item) > at) break;
    found = item;
  }
  return found;
}

function lastHandled(
  trace: ProfileTrace,
  from: number | null,
  on: number | null,
  after: number,
  at: number,
): Flow | undefined {
  let found: Flow | undefined;
  for (const flow of trace.flows.values()) {
    const { sent, handled } = flow;
    if (
      sent?.tid === from &&
      handled?.tid === on &&
      handled.ts >= after &&
      handled.ts <= at &&
      (found?.handled === undefined || handled.ts > found.handled.ts)
    )
      found = flow;
  }
  return found;
}

const ANSWER_WINDOW_US = 5_000;

function sampledSpan(trace: ProfileTrace): { first: number; last: number } {
  const sampled = trace.profiles.flatMap((profile) => [
    profile.samples[0]?.[0] ?? Infinity,
    profile.samples.at(-1)?.[0] ?? -Infinity,
  ]);
  return { first: Math.min(...sampled), last: Math.max(...sampled) };
}

export function probeChains(
  trace: ProfileTrace,
  frameClockMarkMs: number,
  probes: readonly ProbeRecord[],
  place: Place,
): ProbeChain[] {
  const us = (frameMs: number) =>
    trace.markUs + (frameMs - frameClockMarkMs) * 1_000;
  const { first, last } = sampledSpan(trace);
  const profileOf = (tid: number | null) =>
    trace.profiles.find((profile) => profile.tid === tid);
  const containing = (tid: number | null, at: number) =>
    tid === null
      ? undefined
      : lastAtOrBefore(trace.tasks.get(tid) ?? [], at, (task) => task.ts);
  return probes.flatMap((probe) => {
    const matchMs = probe.judgement?.matchMs ?? null;
    const publishedAt = probe.publications?.find(
      (publication) =>
        publication.atMs >= probe.tBeforeMs &&
        publication.changedCollections.includes("events"),
    )?.atMs;
    if (probe.warmup || matchMs === null || publishedAt === undefined)
      return [];
    const commitUs = us(probe.tBeforeMs);
    const frameUs = us(matchMs);
    if (commitUs < first || frameUs > last) return [];
    const publishedUs = us(publishedAt);
    const since = (at: number | undefined) =>
      at === undefined ? null : (at - commitUs) / 1_000;
    const answered = lastHandled(
      trace,
      trace.workerTid,
      trace.mainTid,
      publishedUs - ANSWER_WINDOW_US,
      publishedUs,
    )?.sent?.ts;
    const answering =
      answered === undefined
        ? undefined
        : containing(trace.workerTid, answered);
    const request =
      answering === undefined || answered === undefined
        ? undefined
        : lastHandled(
            trace,
            trace.mainTid,
            trace.workerTid,
            answering.ts,
            answered,
          );
    const posted = request?.sent?.ts;
    const posting =
      posted === undefined ? undefined : containing(trace.mainTid, posted);
    const read =
      posted === undefined
        ? undefined
        : lastAtOrBefore(trace.received, posted, (at) => at);
    const arrived =
      read !== undefined && posting !== undefined && read >= posting.ts
        ? read
        : undefined;
    const painted = lastAtOrBefore(
      trace.paints,
      frameUs,
      (paint) => paint.ts,
    )?.ts;
    const paintedUs =
      painted !== undefined && painted >= publishedUs ? painted : undefined;
    const worker = profileOf(trace.workerTid);
    const main = profileOf(trace.mainTid);
    return [
      {
        k: probe.k,
        leftMs:
          probe.split?.leftMs == null
            ? null
            : probe.split.leftMs - probe.tBeforeMs,
        arrivedMs: since(arrived),
        postedMs: since(arrived === undefined ? undefined : posted),
        startedMs: since(
          arrived === undefined ? undefined : request?.handled?.ts,
        ),
        answeredMs: since(answered),
        publishedMs: (publishedUs - commitUs) / 1_000,
        paintedMs: since(paintedUs),
        frameMs: matchMs - probe.tBeforeMs,
        worker:
          worker === undefined || paintedUs === undefined
            ? null
            : usage(worker, publishedUs, paintedUs, place),
        main:
          main === undefined || paintedUs === undefined
            ? null
            : usage(main, publishedUs, paintedUs, place),
      },
    ];
  });
}

function readProbes(directory: string): ProbeRecord[] {
  const samples = join(directory, "samples");
  return readdirSync(samples)
    .filter((name) => /^probe-\d+\.json$/u.test(name))
    .map(
      (name) =>
        JSON.parse(readFileSync(join(samples, name), "utf8")) as ProbeRecord,
    )
    .sort((left, right) => left.k - right.k);
}

const ms = (value: number | null) => (value === null ? "?" : value.toFixed(1));

function median(values: readonly number[]): number | null {
  if (values.length === 0) return null;
  const sorted = [...values].sort((left, right) => left - right);
  const middle = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 1
    ? (sorted[middle] ?? null)
    : ((sorted[middle - 1] ?? 0) + (sorted[middle] ?? 0)) / 2;
}

const STEPS: readonly (readonly [
  string,
  (chain: ProbeChain) => number | null,
])[] = [
  ["left", (chain) => chain.leftMs],
  ["read", (chain) => chain.arrivedMs],
  ["wire", (chain) => difference(chain.arrivedMs, chain.leftMs)],
  ["to-worker", (chain) => difference(chain.postedMs, chain.arrivedMs)],
  ["wait", (chain) => difference(chain.startedMs, chain.postedMs)],
  ["change", (chain) => difference(chain.answeredMs, chain.startedMs)],
  ["publish", (chain) => difference(chain.publishedMs, chain.answeredMs)],
  ["paint", (chain) => difference(chain.paintedMs, chain.publishedMs)],
  ["frame", (chain) => difference(chain.frameMs, chain.paintedMs)],
  ["w-busy", (chain) => chain.worker?.busyMs ?? null],
  ["m-busy", (chain) => chain.main?.busyMs ?? null],
  ["total", (chain) => chain.frameMs],
];

function difference(to: number | null, from: number | null): number | null {
  return to === null || from === null ? null : to - from;
}

function usageLines(usage: Usage): string[] {
  const share = usage.spanMs === 0 ? 0 : (100 * usage.busyMs) / usage.spanMs;
  const list = (entries: readonly (readonly [string, number])[]) =>
    entries.map(([key, value]) => `    ${ms(value)}  ${key}`);
  return [
    `  busy ${ms(usage.busyMs)} of ${ms(usage.spanMs)} ms (${share.toFixed(0)}%), gc ${ms(usage.gcMs)}, unattributed ${ms(usage.programMs)}`,
    "  self by file:",
    ...list(usage.files),
    "  self:",
    ...list(usage.self),
    "  total:",
    ...list(usage.total),
  ];
}

function summed(usages: readonly (Usage | null)[]): string[] {
  const self = new Map<string, number>();
  for (const usage of usages)
    for (const [key, spent] of usage?.self ?? [])
      self.set(key, (self.get(key) ?? 0) + spent);
  return [...self]
    .sort((left, right) => right[1] - left[1])
    .slice(0, TOP)
    .map(([key, spent]) => `  ${ms(spent)}  ${key}`);
}

export function profileReport(directory: string): string {
  const samples = join(directory, "samples");
  const sync = JSON.parse(
    readFileSync(join(samples, "realtime.trace-sync.json"), "utf8"),
  ) as { readonly frameClockMs: number | null };
  if (sync.frameClockMs === null)
    throw new Error("the run had no frame clock to place the trace on");
  const trace = readProfileTrace(
    traceEventTexts(readFileSync(join(samples, "realtime.trace.json"))),
  );
  const place = sourceMapPlace(join(samples, "maps"));
  const chains = probeChains(
    trace,
    sync.frameClockMs,
    readProbes(directory),
    place,
  );
  const { first, last } = sampledSpan(trace);
  const lines = [
    `traced ${ms((last - first) / 1_000)} ms, ${String(trace.profiles.length)} sampled threads`,
  ];
  for (const profile of trace.profiles)
    lines.push(
      "",
      `== ${profile.thread}, the whole trace`,
      ...usageLines(usage(profile, first, last, place)),
    );
  const cell = (value: string) => value.padStart(10);
  lines.push(
    "",
    "== each probe's steps, ms: left and read from the commit, the rest from the step before; the busy columns from publication to paint",
    `${"probe".padEnd(6)}${STEPS.map(([name]) => cell(name)).join("")}`,
    ...chains.map(
      (chain) =>
        `${String(chain.k).padEnd(6)}${STEPS.map(([, step]) => cell(ms(step(chain)))).join("")}`,
    ),
    `${"median".padEnd(6)}${STEPS.map(([, step]) =>
      cell(
        ms(
          median(
            chains.flatMap((chain) => {
              const value = step(chain);
              return value === null ? [] : [value];
            }),
          ),
        ),
      ),
    ).join("")}`,
    "",
    `== the engine worker from publication to paint, summed over ${String(chains.length)} probes`,
    ...summed(chains.map((chain) => chain.worker)),
    "",
    `== the main thread from publication to paint, summed over ${String(chains.length)} probes`,
    ...summed(chains.map((chain) => chain.main)),
  );
  return `${lines.join("\n")}\n`;
}

if (import.meta.url === `file://${process.argv[1] ?? ""}`) {
  const directory = process.argv.slice(2).find((argument) => argument !== "--");
  if (directory === undefined) {
    process.stderr.write("usage: pnpm bench:profile <run directory>\n");
    process.exit(2);
  }
  process.stdout.write(profileReport(directory));
}
