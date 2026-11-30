/** The `calque dev` server a run prepares and serves from, and the hold for its brotli artifact. */
import { spawn, spawnSync } from "node:child_process";
import { closeSync, existsSync, openSync, readFileSync, rmSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import type { BenchOptions } from "./bench-conditions.ts";
import { hrtimeMs } from "./bench-host.ts";
import { BENCH_LABEL } from "./bench-postgres.ts";
import { delay } from "./demo-process.ts";
import {
  type ChildHandle,
  configuredRelations,
  isCalqueReadinessResponse,
  runChecked,
} from "./demo.ts";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "..");

export const CONFIG_PATH = join(
  root,
  "client/examples/incidents/calque.config.json",
);

export const PREPARATION_TIMEOUT_MS = 900_000;

/** The longest a run holds its reference pass for a line of calque's log. */
const LOG_HOLD_TIMEOUT_MS = 300_000;

/**
 * `calque dev` from an image, on the run's Docker network, with its state on
 * a named volume, publishing its two ports on the host's loopback address at
 * the same numbers.
 */
export interface CalqueContainer {
  readonly image: string;
  readonly name: string;
  readonly network: string;
  readonly volume: string;
  /** The source as the container reaches it on `network`. */
  readonly databaseUrl: string;
}

/** Where the volume is mounted: the image's own, owned by its user. */
const CONTAINER_VOLUME_PATH = "/var/lib/calque";
const CONTAINER_STATE = `${CONTAINER_VOLUME_PATH}/dev`;

/**
 * The upstream resolver every candidate container gets: a documentation
 * address nothing answers on, so only names on the run's network resolve.
 */
export const UNROUTABLE_DNS = "192.0.2.1";

function dockerQuiet(arguments_: readonly string[]): boolean {
  return (
    spawnSync("docker", arguments_, { stdio: "ignore", timeout: 120_000 })
      .status === 0
  );
}

export interface CalqueServer {
  readonly handle: ChildHandle;
  /** The process's pid on this host, or null for a container's. */
  readonly pid: number | null;
  /** The container it runs in, or null on this host. */
  readonly container: string | null;
  /** The loopback address the bench itself reads `/readyz` from. */
  readonly endpoint: string;
  /** The address the browser reaches calque at: the edge's, when there is one. */
  readonly publicEndpoint: string;
  /** The loopback metrics listener the bench scrapes `/metrics` from. */
  readonly metricsEndpoint: string;
  readonly log: string;
}

export function startCalque(
  calque: string,
  stateDirectory: string,
  port: number,
  metricsPort: number,
  pageOrigin: string,
  publicBaseUrl: string | null,
  environment: NodeJS.ProcessEnv,
  log: string,
  devArguments: readonly string[],
  container: CalqueContainer | null = null,
): CalqueServer {
  const arguments_ = [
    "dev",
    "--state-dir",
    container === null ? stateDirectory : CONTAINER_STATE,
    ...configuredRelations(readFileSync(CONFIG_PATH, "utf8")).flatMap(
      (table) => ["--table", table],
    ),
    "--allow-origin",
    pageOrigin,
    "--port",
    String(port),
    ...(container === null ? [] : ["--bind-address", "0.0.0.0"]),
    "--metrics-port",
    String(metricsPort),
    ...(publicBaseUrl === null ? [] : ["--public-base-url", publicBaseUrl]),
    ...devArguments,
    "--acknowledge-disposable-source",
  ];
  const fd = openSync(log, "a");
  // Attached, so the container's output is the log and `docker run` exits
  // with it; `--init` passes the signal `stopChild` sends on to calque.
  const child =
    container === null
      ? spawn(calque, arguments_, {
          cwd: root,
          env: environment,
          stdio: ["ignore", fd, fd],
          detached: true,
        })
      : spawn(
          "docker",
          [
            "run",
            "--rm",
            "--init",
            "--name",
            container.name,
            "--label",
            BENCH_LABEL,
            "--network",
            container.network,
            "--dns",
            UNROUTABLE_DNS,
            "-p",
            `127.0.0.1:${String(port)}:${String(port)}`,
            "-p",
            `127.0.0.1:${String(metricsPort)}:${String(metricsPort)}`,
            "-v",
            `${container.volume}:${CONTAINER_VOLUME_PATH}`,
            "-e",
            "CALQUE_DATABASE_URL",
            ...(environment.RUST_LOG === undefined ? [] : ["-e", "RUST_LOG"]),
            container.image,
            ...arguments_,
          ],
          {
            cwd: root,
            env: {
              ...process.env,
              CALQUE_DATABASE_URL: container.databaseUrl,
              RUST_LOG: environment.RUST_LOG,
            },
            stdio: ["ignore", fd, fd],
            detached: true,
          },
        );
  closeSync(fd);
  if (child.pid === undefined) throw new Error("calque dev did not start");
  const exited = new Promise<{
    code: number | null;
    signal: NodeJS.Signals | null;
  }>((resolveExit, rejectExit) => {
    child.once("error", rejectExit);
    child.once("exit", (code, signal) => resolveExit({ code, signal }));
  });
  return {
    handle: {
      label: "calque",
      child,
      exited,
      // A `docker run` killed after its grace leaves the container running.
      ...(container === null
        ? {}
        : { cleanup: () => void dockerQuiet(["rm", "-f", container.name]) }),
    },
    pid: container === null ? child.pid : null,
    container: container?.name ?? null,
    endpoint: `http://127.0.0.1:${String(port)}`,
    publicEndpoint: publicBaseUrl ?? `http://127.0.0.1:${String(port)}`,
    metricsEndpoint: `http://127.0.0.1:${String(metricsPort)}`,
    log,
  };
}

/** Milliseconds from `startedMs` to the first 204 from `/readyz`, or a failure. */
export async function waitForReady(
  server: CalqueServer,
  startedMs: number,
): Promise<{ readonly ms: number } | { readonly failure: string }> {
  let exited: string | null = null;
  void server.handle.exited.then(({ code, signal }) => {
    exited = `calque dev exited (${String(code ?? signal)})`;
  });
  while (hrtimeMs() - startedMs < PREPARATION_TIMEOUT_MS) {
    if (exited) return { failure: exited };
    const ready = await fetch(`${server.endpoint}/readyz`, {
      signal: AbortSignal.timeout(1_000),
    })
      .then((response) => isCalqueReadinessResponse(response))
      .catch(() => false);
    if (ready) return { ms: hrtimeMs() - startedMs };
    await delay(25);
  }
  return {
    failure: `no 204 from /readyz within ${String(PREPARATION_TIMEOUT_MS)} ms`,
  };
}

interface LogHold {
  readonly text: string;
  /** From the hold's start to the line, the server's exit, or the timeout. */
  readonly heldMs: number;
  readonly logged: boolean;
}

/**
 * Waits until the log at `logPath` has a line containing `text`, for at most
 * `timeoutMs`, or until `exited` settles.
 */
export async function holdUntilLogged(
  logPath: string,
  exited: Promise<unknown>,
  text: string,
  timeoutMs = LOG_HOLD_TIMEOUT_MS,
): Promise<LogHold> {
  let ended = false;
  void exited.finally(() => {
    ended = true;
  });
  const started = hrtimeMs();
  for (;;) {
    const logged = readFileSync(logPath, "utf8").includes(text);
    const heldMs = hrtimeMs() - started;
    if (logged || ended || heldMs >= timeoutMs) return { text, heldMs, logged };
    await delay(100);
  }
}

export function destroyState(
  calque: string,
  stateDirectory: string,
  environment: NodeJS.ProcessEnv,
  container: CalqueContainer | null = null,
): void {
  if (container !== null) {
    dockerQuiet(["rm", "-f", container.name]);
    const mounted = [
      "run",
      "--rm",
      "--label",
      BENCH_LABEL,
      "--network",
      container.network,
      "--dns",
      UNROUTABLE_DNS,
      "-v",
      `${container.volume}:${CONTAINER_VOLUME_PATH}`,
    ];
    if (
      dockerQuiet(["volume", "inspect", container.volume]) &&
      dockerQuiet([
        ...mounted,
        "--entrypoint",
        "test",
        container.image,
        "-e",
        `${CONTAINER_STATE}/state.json`,
      ])
    )
      runChecked(
        "docker",
        [
          ...mounted,
          "-e",
          "CALQUE_DATABASE_URL",
          container.image,
          "destroy",
          "--state-dir",
          CONTAINER_STATE,
          "--yes",
        ],
        {
          env: { ...process.env, CALQUE_DATABASE_URL: container.databaseUrl },
        },
      );
    dockerQuiet(["volume", "rm", "-f", container.volume]);
    return;
  }
  if (existsSync(join(stateDirectory, "state.json")))
    runChecked(calque, ["destroy", "--state-dir", stateDirectory, "--yes"], {
      env: environment,
    });
  // A preparation that failed before writing its state leaves only files.
  rmSync(stateDirectory, { recursive: true, force: true });
}

/**
 * Matches calque's line for a cut's brotli artifact, plain or packed
 * (`packed-brotli-large-window artifact published`).
 */
export const BROTLI_PUBLISHED_LOG = "brotli-large-window artifact published";

/**
 * The log line a run waits for before its first sample: the one it was given,
 * or calque's brotli publication, so a run measures the object calque serves
 * once its encodes are done. A realtime-only run holds too: its page loads the
 * artifact.
 */
export function holdText(
  options: Pick<BenchOptions, "holdUntilLogged">,
): string {
  return options.holdUntilLogged ?? BROTLI_PUBLISHED_LOG;
}

/**
 * Why a run stops after `hold`, or null where it goes on. A run's own hold
 * that ended without its line would measure some other object than calque's
 * brotli one; a hold `--hold-until-logged` named is recorded either way.
 */
export function holdFailure(
  options: Pick<BenchOptions, "holdUntilLogged">,
  hold: LogHold,
): string | null {
  return hold.logged || options.holdUntilLogged !== null
    ? null
    : `calque did not log "${hold.text}" in ${(hold.heldMs / 1000).toFixed(0)} s, so the run has no brotli object of calque's, packed or plain, to measure; --hold-until-logged names another line to wait for`;
}

/** The `client.env` `calque dev` wrote into its state directory. */
export function readClientEnv(
  server: CalqueServer,
  stateDirectory: string,
): string {
  if (server.container === null)
    return readFileSync(join(stateDirectory, "client.env"), "utf8");
  return runChecked("docker", [
    "exec",
    server.container,
    "cat",
    `${CONTAINER_STATE}/client.env`,
  ]).stdout;
}

/** The bytes under `calque dev`'s state directory. */
export function stateBytes(
  server: CalqueServer,
  stateDirectory: string,
): number {
  const { stdout } =
    server.container === null
      ? runChecked("du", ["-sk", stateDirectory])
      : runChecked("docker", [
          "exec",
          server.container,
          "du",
          "-sk",
          CONTAINER_STATE,
        ]);
  return Number(stdout.trim().split(/\s+/u)[0]) * 1024;
}
