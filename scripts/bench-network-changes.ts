/**
 * The host's network changes while a run lasts, and the judged samples they
 * disturbed. When macOS republishes an interface's addresses or DNS servers,
 * Chrome takes it as an address change and closes every HTTP/2 session,
 * loopback ones included: a request in flight fails with
 * `ERR_NETWORK_CHANGED`, and the page asks again after its retry delay.
 * configd logs each change as "network changed" in the unified log, which
 * this reads once the run ends.
 */
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";

import { judgedWindows, parsed, readRecords } from "./bench-docker-events.ts";
import { execFileAsync } from "./bench-host.ts";

export const NETWORK_CHANGES_FILE = "network-changes.jsonl";

/**
 * How long before a sample a change still disturbs it: the notices of one
 * change span about 300 ms, and the page's stream reopens up to 300 ms after
 * the last.
 */
export const NETWORK_CHANGE_LEAD_MS = 1_000;

const PREDICATE =
  'process == "configd" AND eventMessage BEGINSWITH "network changed"';

/** On this host's clock. The message, which names the host's addresses, is not kept. */
export interface NetworkChange {
  readonly atMs: number;
}

const LOG_TIMESTAMP =
  /^(\d{4}-\d\d-\d\d) (\d\d:\d\d:\d\d)(\.\d{1,3})?\d*([+-]\d\d)(\d\d)$/u;

/** `log show`'s `--start` or `--end`: UTC, with its offset, so no hour is ambiguous. */
export function logTime(atMs: number): string {
  const [date, time] = new Date(atMs).toISOString().split("T");
  return `${date ?? ""} ${time?.slice(0, 8) ?? ""}+0000`;
}

/** One line of `log show --style ndjson`, or null. */
export function networkChange(line: string): NetworkChange | null {
  const entry = parsed<{ timestamp?: unknown; eventMessage?: unknown }>(line);
  if (
    typeof entry?.timestamp !== "string" ||
    typeof entry.eventMessage !== "string" ||
    !entry.eventMessage.startsWith("network changed")
  )
    return null;
  const stamp = LOG_TIMESTAMP.exec(entry.timestamp);
  if (stamp === null) return null;
  const [, date, time, fraction = "", hours, minutes] = stamp;
  const atMs = Date.parse(
    `${date ?? ""}T${time ?? ""}${fraction}${hours ?? ""}:${minutes ?? ""}`,
  );
  return Number.isFinite(atMs) ? { atMs } : null;
}

export interface NetworkReading {
  readonly recorded: boolean;
  readonly failure: string | null;
}

type RunLog = (
  file: string,
  args: readonly string[],
) => Promise<{ readonly stdout: string }>;

/**
 * Writes the host's network changes from `NETWORK_CHANGE_LEAD_MS` before
 * `fromMs` until `toMs` to the run's `network-changes.jsonl`. The log is read
 * only when its output ends on the count `log show` closes with.
 */
export async function readNetworkChanges(
  directory: string,
  fromMs: number,
  toMs: number,
  platform: NodeJS.Platform = process.platform,
  runLog: RunLog = (file, args) =>
    execFileAsync(file, args, {
      maxBuffer: 64 * 1024 * 1024,
      timeout: 120_000,
    }),
): Promise<NetworkReading> {
  if (platform !== "darwin")
    return {
      recorded: false,
      failure: `network changes are read from macOS's unified log, and this host runs ${platform}`,
    };
  let lines: string[];
  try {
    const { stdout } = await runLog("/usr/bin/log", [
      "show",
      "--style",
      "ndjson",
      "--start",
      logTime(fromMs - NETWORK_CHANGE_LEAD_MS),
      "--end",
      logTime(toMs + 1_000),
      "--predicate",
      PREDICATE,
    ]);
    lines = stdout.split("\n").filter((line) => line.trim() !== "");
  } catch (error) {
    return { recorded: false, failure: `log show failed: ${message(error)}` };
  }
  const closing = parsed<{ finished?: unknown }>(lines.at(-1) ?? "");
  if (closing?.finished !== 1)
    return {
      recorded: false,
      failure: "log show's output ended before the count it closes with",
    };
  try {
    writeFileSync(
      join(directory, NETWORK_CHANGES_FILE),
      lines
        .flatMap((line) => networkChange(line) ?? [])
        .map((change) => `${JSON.stringify(change)}\n`)
        .join(""),
    );
  } catch (error) {
    return {
      recorded: false,
      failure: `the changes could not be written: ${message(error)}`,
    };
  }
  return { recorded: true, failure: null };
}

const message = (error: unknown) =>
  error instanceof Error ? error.message : String(error);

export interface NetworkDisturbance {
  readonly sample: string;
  readonly changes: readonly number[];
}

/**
 * Each visit or probe with a network change in its window or the
 * `NETWORK_CHANGE_LEAD_MS` before it. A probe whose record says when it
 * committed and painted takes that span, not its session's window. A
 * preparation never reaches the browser, so no change disturbs it.
 */
export function networkDisturbed(
  windows: ReturnType<typeof judgedWindows>,
  changes: readonly NetworkChange[],
): NetworkDisturbance[] {
  return windows.flatMap(({ sample, opens, closes, spanMs }) => {
    if (sample.startsWith("prepare-")) return [];
    const [from, to] = spanMs ?? [opens, closes];
    const inside = changes
      .filter(
        (change) =>
          change.atMs >= from - NETWORK_CHANGE_LEAD_MS && change.atMs <= to,
      )
      .map((change) => change.atMs);
    return inside.length === 0 ? [] : [{ sample, changes: inside }];
  });
}

/** What summary.json records of the run's network changes; never throws. */
export function networkChangesSummary(
  directory: string,
  startMs: number,
  reading: NetworkReading | null,
): object {
  try {
    const path = join(directory, NETWORK_CHANGES_FILE);
    const changes = existsSync(path)
      ? readFileSync(path, "utf8")
          .split("\n")
          .flatMap((line) => parsed<NetworkChange>(line) ?? [])
      : [];
    return {
      file: NETWORK_CHANGES_FILE,
      recorded: reading?.recorded ?? false,
      failure: reading === null ? "the log was never read" : reading.failure,
      leadMs: NETWORK_CHANGE_LEAD_MS,
      changes: changes.length,
      disturbed: networkDisturbed(
        judgedWindows(readRecords(directory), startMs),
        changes,
      ),
    };
  } catch (error) {
    return {
      file: NETWORK_CHANGES_FILE,
      recorded: false,
      failure: `the changes could not be read: ${String(error)}`,
    };
  }
}
