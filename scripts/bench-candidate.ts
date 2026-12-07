/**
 * A server a run measures in place of `calque dev` on the host
 * (`--candidate <module>`), with what the run reads of it from outside: the
 * cgroup sampler, the storage it holds and the replication slots it confirms.
 *
 * A candidate is either `calque dev` from an image (`CalqueCandidate`), which
 * the run starts, holds and reads as it does the host's, or another sync
 * server (`ServiceCandidate`) whose module starts its own containers. Either
 * way the run owns PostgreSQL, the seed, the edge, the shaper, the browser,
 * the page server, the oracles and the records.
 */
import { spawn, spawnSync } from "node:child_process";
import { createWriteStream, type WriteStream } from "node:fs";
import { request } from "node:http";
import { isAbsolute, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { BROWSER_ACCEPT_ENCODING } from "./bench-brotli.ts";
import { calquePath } from "./bench-edge.ts";
import { hrtimeMs } from "./bench-host.ts";
import { BENCH_LABEL, runSql } from "./bench-postgres.ts";
import { delay } from "./demo-process.ts";

/** A role on the source and its password. */
export interface Role {
  readonly user: string;
  readonly password: string;
}

/** What the run tells a candidate about itself. */
export interface CandidateRun {
  /** The run's directory; a candidate writes its logs under `logs/`. */
  readonly directory: string;
  /** The Docker network the run's PostgreSQL container is on. */
  readonly network: string;
  /** The source, as a container on `network` reaches it. */
  readonly postgres: {
    readonly host: string;
    readonly port: number;
    readonly database: string;
    /** The bootstrap superuser, for the roles and databases a candidate makes. */
    readonly superuser: Role;
    /** The role that owns every table in `schema`; it has REPLICATION. */
    readonly owner: Role;
    /** The loopback port PostgreSQL publishes on the host, for host-side setup and readers. */
    readonly hostPort: number;
  };
  readonly schema: string;
  /** The tables, in seed order: every table after those it references. */
  readonly tables: readonly string[];
  /**
   * The loopback port on the host the candidate's sync server publishes. The
   * edge proxies the browser's shaped port to it.
   */
  readonly syncPort: number;
  /**
   * The sync server's base URL as the browser reaches it: the page's origin
   * at `SAME_ORIGIN_PATH` for calque under the edge's default, or the edge's
   * origin for the sync server under `--own-origin`.
   */
  readonly syncOrigin: string;
  /** The page's origin as the browser reaches it. */
  readonly pageOrigin: string;
  /**
   * The page server's own loopback port on the host, plain HTTP and
   * unshaped, for a server that calls the application's backend beside the
   * page, such as a query endpoint the sync server calls.
   */
  readonly pagePort: number;
}

interface CandidateBase {
  /** The arm a run's records name. */
  readonly arm: string;
  /**
   * Builds the page and pulls or builds the images, once a run and before
   * PostgreSQL starts. Resolves with the built page's directory.
   */
  build(): Promise<{ readonly pageRoot: string }>;
  readonly edgeEncode?: boolean;
  readonly sourceCpuset?: string;
}

/**
 * `calque dev` from `calqueImage`, on the run's network, with its state on a
 * named volume. The page is a build of the incidents page, whose `index.html`
 * the page server renders the connection and the plan into, as for the
 * host's `calque dev`.
 */
export interface CalqueCandidate extends CandidateBase {
  readonly calqueImage: string;
}

/** Another sync server, started by its own module. */
export interface ServiceCandidate extends CandidateBase {
  /**
   * Removes every container, volume, database, role, publication and
   * replication slot the candidate made, so the next `start` meets empty
   * storage. Safe to call when nothing exists.
   */
  destroy(run: CandidateRun): Promise<void>;
  /**
   * Starts the server on empty storage and resolves at the first success of
   * its own readiness check, writing its containers' output to `logPath`.
   */
  start(run: CandidateRun, logPath: string): Promise<void>;
  /**
   * Reads the complete set once through the candidate's own protocol, from
   * the host over loopback and outside the shaped link, and resolves with
   * each table's row count from those responses.
   */
  read(run: CandidateRun): Promise<Readonly<Record<string, number>>>;
  /** Stops the server, keeping its storage. */
  stop(run: CandidateRun): Promise<void>;
  /**
   * What the page server renders, as JSON, into the build's
   * `<script type="application/json" id="comp-connection"></script>`.
   */
  connection(run: CandidateRun): unknown;
  /**
   * Answers a request to the page's origin that names no file of the build,
   * or null for the page server's own 404.
   */
  handle?(run: CandidateRun, request: Request): Promise<Response | null>;
  /** The candidate's containers, for the cgroup sampler. */
  containers(run: CandidateRun): readonly string[];
}

export type Candidate = CalqueCandidate | ServiceCandidate;

export function isCalqueCandidate(
  candidate: Candidate,
): candidate is CalqueCandidate {
  return "calqueImage" in candidate;
}

/** The element of a service candidate's page the page server fills. */
export const CANDIDATE_CONNECTION_ELEMENT = "comp-connection";

/** The module `--candidate` names, resolved from the repository root. */
export async function loadCandidate(
  root: string,
  path: string,
): Promise<{ readonly candidate: Candidate; readonly modulePath: string }> {
  const modulePath = isAbsolute(path) ? path : resolve(root, path);
  const loaded = (await import(pathToFileURL(modulePath).href)) as {
    default?: unknown;
  };
  const candidate = loaded.default as Partial<Record<string, unknown>> | null;
  const methods =
    candidate !== null &&
    typeof candidate === "object" &&
    "calqueImage" in candidate
      ? ["build"]
      : [
          "build",
          "destroy",
          "start",
          "read",
          "stop",
          "connection",
          "containers",
        ];
  if (
    candidate === null ||
    typeof candidate !== "object" ||
    typeof candidate.arm !== "string" ||
    methods.some((method) => typeof candidate[method] !== "function")
  )
    throw new Error(
      `${path} does not default-export a candidate: an arm and ${methods.join(", ")}`,
    );
  return { candidate: candidate as unknown as Candidate, modulePath };
}

// The cgroup sampler ---------------------------------------------------------

/** How often the sampler reads every container's cgroup. */
export const CGROUP_INTERVAL_MS = 250;

export const CGROUP_SAMPLER_CONTAINER = "calque-bench-cgroup";

/**
 * Reads, without starting a process, each container's memory and CPU; a
 * line `T` opens a tick. The first line of `cpu.stat` is `usage_usec`.
 */
const SAMPLER_SCRIPT = `cd /host-cgroup/docker || exit 1
while :; do
  echo T
  for d in */; do
    id=\${d%/}
    read -r m < "$id/memory.current" 2>/dev/null || continue
    read -r k u < "$id/cpu.stat" 2>/dev/null || continue
    echo "$id $m $u"
  done
  sleep 0.25
done
`;

interface CgroupReading {
  /** The host's monotonic milliseconds at the tick. */
  readonly ms: number;
  readonly memoryBytes: number;
  readonly cpuMicroseconds: number;
}

/** A container's use over a span, from the sampler's ticks. */
export interface CgroupSpan {
  readonly container: string;
  /** CPU seconds from the span's start to its end; a container born inside the span starts at zero. */
  readonly cpuSeconds: number | null;
  readonly peakMemoryBytes: number | null;
  /** memory.current at the span's end less at its start. */
  readonly memoryDeltaBytes: number | null;
  readonly samples: number;
}

/**
 * One container with the Docker VM's `/sys/fs/cgroup` mounted read only,
 * reading every container's `memory.current` and `cpu.stat` every
 * `CGROUP_INTERVAL_MS`. Each tick is stamped with the host's clock as it
 * arrives, and written to `path` as `ms id memory usage_usec`.
 */
export class CgroupSampler {
  readonly #byId = new Map<string, CgroupReading[]>();
  readonly #out: WriteStream;
  #child: ReturnType<typeof spawn> | null = null;
  #tick = 0;
  #buffered = "";

  constructor(
    readonly image: string,
    path: string,
  ) {
    this.#out = createWriteStream(path);
  }

  start(): void {
    spawnSync("docker", ["rm", "-f", CGROUP_SAMPLER_CONTAINER], {
      stdio: "ignore",
    });
    const child = spawn(
      "docker",
      [
        "run",
        "--rm",
        "--name",
        CGROUP_SAMPLER_CONTAINER,
        "--label",
        BENCH_LABEL,
        "--cgroupns",
        "host",
        "--network",
        "none",
        "-v",
        "/sys/fs/cgroup:/host-cgroup:ro",
        "--entrypoint",
        "sh",
        this.image,
        "-c",
        SAMPLER_SCRIPT,
      ],
      { stdio: ["ignore", "pipe", "ignore"] },
    );
    child.stdout.setEncoding("utf8");
    child.stdout.on("data", (chunk: string) => {
      this.#buffered += chunk;
      const lines = this.#buffered.split("\n");
      this.#buffered = lines.pop() ?? "";
      for (const line of lines) this.#line(line);
    });
    this.#child = child;
  }

  #line(line: string): void {
    if (line === "T") {
      this.#tick = hrtimeMs();
      return;
    }
    const [id, memory, usage] = line.split(" ");
    const memoryBytes = Number(memory);
    const cpuMicroseconds = Number(usage);
    if (
      id === undefined ||
      !Number.isFinite(memoryBytes) ||
      !Number.isFinite(cpuMicroseconds)
    )
      return;
    const readings = this.#byId.get(id) ?? [];
    readings.push({ ms: this.#tick, memoryBytes, cpuMicroseconds });
    this.#byId.set(id, readings);
    this.#out.write(
      `${this.#tick.toFixed(1)}\t${id}\t${memory ?? ""}\t${usage ?? ""}\n`,
    );
  }

  /** Whether a tick has arrived, so spans read something. */
  async ready(timeoutMs = 30_000): Promise<void> {
    const deadline = hrtimeMs() + timeoutMs;
    while (this.#byId.size === 0) {
      if (hrtimeMs() > deadline)
        throw new Error("the cgroup sampler read no container in 30 s");
      await delay(50);
    }
  }

  /** Waits for one more tick, so a span's end has a reading after it. */
  async settle(): Promise<void> {
    const after = hrtimeMs();
    const deadline = after + 10 * CGROUP_INTERVAL_MS;
    while (this.#tick <= after && hrtimeMs() < deadline) await delay(20);
  }

  /** `name`'s use from `fromMs` to `toMs` on the host's clock. */
  span(
    name: string,
    id: string | null,
    fromMs: number,
    toMs: number,
  ): CgroupSpan {
    const readings = id === null ? [] : (this.#byId.get(id) ?? []);
    const before = readings.filter((reading) => reading.ms <= fromMs).at(-1);
    const inside = readings.filter(
      (reading) => reading.ms > fromMs && reading.ms <= toMs,
    );
    const end = inside.at(-1) ?? before;
    const startCpu = before?.cpuMicroseconds ?? 0;
    const startMemory = before?.memoryBytes ?? 0;
    const peak = [...(before ? [before] : []), ...inside].reduce<number | null>(
      (max, reading) => Math.max(max ?? 0, reading.memoryBytes),
      null,
    );
    return {
      container: name,
      cpuSeconds:
        end === undefined ? null : (end.cpuMicroseconds - startCpu) / 1e6,
      peakMemoryBytes: peak,
      memoryDeltaBytes:
        end === undefined ? null : end.memoryBytes - startMemory,
      samples: inside.length,
    };
  }

  async stop(): Promise<void> {
    const child = this.#child;
    this.#child = null;
    if (child !== null) {
      spawnSync("docker", ["rm", "-f", CGROUP_SAMPLER_CONTAINER], {
        stdio: "ignore",
      });
      if (child.exitCode === null)
        await new Promise<void>((done) => child.once("exit", () => done()));
    }
    await new Promise<void>((done) => this.#out.end(() => done()));
  }
}

/** A running container's id, or null when there is none of that name. */
export function containerId(name: string): string | null {
  const result = spawnSync(
    "docker",
    ["inspect", "--type", "container", "--format", "{{.Id}}", name],
    { encoding: "utf8" },
  );
  return result.status === 0 ? result.stdout.trim() : null;
}

/** `names`' use from `fromMs` to `toMs`, each read with its id now. */
export function containerSpans(
  sampler: CgroupSampler,
  names: readonly string[],
  fromMs: number,
  toMs: number,
): CgroupSpan[] {
  return names.map((name) =>
    sampler.span(name, containerId(name), fromMs, toMs),
  );
}

// Storage --------------------------------------------------------------------

/** What a candidate holds once it holds the complete set. */
export interface CandidateStorage {
  /** Each named volume of the candidate's containers, in bytes. */
  readonly volumes: Readonly<Record<string, number | null>>;
  /** Each database on the source other than the seeded one, in bytes. */
  readonly databases: Readonly<Record<string, number>>;
  /** Each replication slot, by the WAL it retains, in bytes. */
  readonly slots: Readonly<Record<string, number | null>>;
}

function volumesOf(container: string): string[] {
  const result = spawnSync(
    "docker",
    [
      "inspect",
      "--type",
      "container",
      "--format",
      '{{range .Mounts}}{{if eq .Type "volume"}}{{.Name}}{{"\\n"}}{{end}}{{end}}',
      container,
    ],
    { encoding: "utf8" },
  );
  return result.status === 0
    ? result.stdout.split("\n").filter((line) => line.length > 0)
    : [];
}

function volumeBytes(image: string, volume: string): number | null {
  const result = spawnSync(
    "docker",
    [
      "run",
      "--rm",
      "--label",
      BENCH_LABEL,
      "--network",
      "none",
      "-v",
      `${volume}:/volume:ro`,
      "--entrypoint",
      "du",
      image,
      "-sb",
      "/volume",
    ],
    { encoding: "utf8" },
  );
  const bytes = Number(result.stdout.trim().split(/\s+/u)[0]);
  return result.status === 0 && Number.isFinite(bytes) ? bytes : null;
}

export function readStorage(
  image: string,
  containers: readonly string[],
  database: string,
  adminEnvironment: NodeJS.ProcessEnv,
): CandidateStorage {
  const volumes = Object.fromEntries(
    containers
      .flatMap((container) => volumesOf(container))
      .map((volume) => [volume, volumeBytes(image, volume)]),
  );
  const rows = (sql: string) =>
    runSql(sql, adminEnvironment)
      .split("\n")
      .filter((line) => line.length > 0)
      .map((line) => line.split("\t"));
  const databases = Object.fromEntries(
    rows(
      `SELECT datname, pg_database_size(datname) FROM pg_database WHERE NOT datistemplate AND datname NOT IN ('postgres', '${database}') ORDER BY datname;\n`,
    ).map(([name = "", bytes = ""]) => [name, Number(bytes)]),
  );
  const slots = Object.fromEntries(
    rows(
      "SELECT slot_name, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint FROM pg_replication_slots ORDER BY slot_name;\n",
    ).map(([name = "", bytes = ""]) => [
      name,
      bytes === "" ? null : Number(bytes),
    ]),
  );
  return { volumes, databases, slots };
}

// Replication slots ----------------------------------------------------------

/** How long a candidate's slots have to confirm writes before the run fails. */
const SLOT_CONFIRM_TIMEOUT_MS = 180_000;

/**
 * Waits until every logical slot on the source has confirmed a position past
 * `lsn`, one `betweenVisitsLsn` took inside the last write, so the candidate
 * has taken the writes before the next visit. A slot that confirms only the
 * transactions it applied, as calque's does, never confirms the WAL written
 * after them, so the target is the last write's own commit rather than the
 * source's current position. Resolves with the wait, or throws at the timeout.
 */
export async function waitForSlotsToConfirm(
  adminEnvironment: NodeJS.ProcessEnv,
  lsn: string,
): Promise<{
  readonly lsn: string;
  readonly waitedMs: number;
  readonly slots: number;
}> {
  const started = hrtimeMs();
  for (;;) {
    const [total = "0", behind = "0"] = runSql(
      `SELECT count(*), count(*) FILTER (WHERE confirmed_flush_lsn IS NULL OR confirmed_flush_lsn <= '${lsn}') FROM pg_replication_slots WHERE slot_type = 'logical';\n`,
      adminEnvironment,
    )
      .trim()
      .split("\t");
    if (Number(total) > 0 && Number(behind) === 0)
      return { lsn, waitedMs: hrtimeMs() - started, slots: Number(total) };
    if (hrtimeMs() - started > SLOT_CONFIRM_TIMEOUT_MS)
      throw new Error(
        Number(total) === 0
          ? "the source has no logical replication slot to confirm the writes"
          : `${behind} of ${total} logical slots had not confirmed past ${lsn} after ${String(SLOT_CONFIRM_TIMEOUT_MS / 1_000)} s`,
      );
    await delay(50);
  }
}

// Calque's reader --------------------------------------------------------------

interface PlannedRuntime {
  readonly artifacts: readonly {
    readonly selectedRepresentation: {
      readonly representationId: string;
      readonly downloadUrl: string;
      readonly encodedBytes: number;
    };
    readonly runtime: {
      readonly tables: readonly {
        readonly sourceTable: string;
        readonly rowCount: number;
      }[];
    };
  }[];
}

function downloadedBytes(url: string): Promise<number> {
  return new Promise((resolveBytes, reject) => {
    const sent = request(
      url,
      { headers: { "accept-encoding": BROWSER_ACCEPT_ENCODING } },
      (response) => {
        if (response.statusCode !== 200) {
          response.resume();
          reject(
            new Error(`the artifact answered ${String(response.statusCode)}`),
          );
          return;
        }
        let bytes = 0;
        response.on("data", (chunk: Buffer) => (bytes += chunk.byteLength));
        response.on("end", () => resolveBytes(bytes));
        response.on("error", reject);
      },
    );
    sent.on("error", reject);
    sent.end();
  });
}

/** Each artifact a calque plan selects, as its representation's id and encoded bytes. */
export function planRepresentations(planText: string): string[] {
  return (JSON.parse(planText) as PlannedRuntime).artifacts.map(
    ({ selectedRepresentation: { representationId, encodedBytes } }) =>
      `${representationId} ${String(encodedBytes)}`,
  );
}

/**
 * Calque's complete set as a reader outside the browser takes it: the plan
 * `planText` answers, and every artifact it selects downloaded whole from
 * `endpoint`, calque's loopback address. Resolves with each table's rows as
 * the plan's runtime declares them, once every download held the bytes the
 * plan names.
 */
export async function readCalquePlan(
  planText: string,
  endpoint: string,
): Promise<Record<string, number>> {
  const plan = JSON.parse(planText) as PlannedRuntime;
  const counts: Record<string, number> = {};
  for (const artifact of plan.artifacts) {
    const { downloadUrl, encodedBytes } = artifact.selectedRepresentation;
    const parsed = new URL(downloadUrl);
    const bytes = await downloadedBytes(
      new URL(`${calquePath(parsed)}${parsed.search}`, endpoint).href,
    );
    if (bytes !== encodedBytes)
      throw new Error(
        `the artifact held ${String(bytes)} bytes and the plan names ${String(encodedBytes)}`,
      );
    for (const table of artifact.runtime.tables)
      counts[table.sourceTable] =
        (counts[table.sourceTable] ?? 0) + table.rowCount;
  }
  return counts;
}
