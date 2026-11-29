/**
 * `--burst <n>`'s first visits: n clients that open the page at once, beside
 * one of `--cold-under-load`'s first visits, while the realtime session's
 * writes run. Each asks for a plan through the client's own `renderBootstrap`,
 * downloads the artifact object the plan selected, and catches up from the
 * artifact's cut to the plan's fence as the page does, asking for folded
 * batches. Every batch passes the protocol's fail-closed `ChangeStreamState`,
 * which checks each frame's digest, the batch's frame count and digest, and
 * that the stream ends on the fence.
 *
 * The clients run in a child process, so their work stays off the bench's
 * event loop. The child samples calque's resident memory from before the
 * clients start until the last one is ready, and says when they start, so
 * the browser's own first visit opens beside them.
 */
import { execFile, spawn } from "node:child_process";
import { request as httpRequest, type IncomingMessage } from "node:http";
import { createRequire } from "node:module";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath, pathToFileURL } from "node:url";
import { Transform } from "node:stream";
import { createZstdDecompress } from "node:zlib";

import {
  type BootstrapStart,
  lastFramePayload,
  latency,
  type Latency,
  onOrigin,
} from "./bench-background.ts";
import { BROWSER_ACCEPT_ENCODING } from "./bench-brotli.ts";
import type { Run } from "./bench-context.ts";
import { log, writeRecord } from "./bench-record.ts";

const root = fileURLToPath(new URL("..", import.meta.url));
const CHANGE_MEDIA_TYPE = "application/vnd.calque.change.v1+protobuf";
/** The worker's: a catch-up's response may stay open this long. */
const CATCH_UP_WAIT_MS = 120_000;
const MAX_BATCH_TRANSACTIONS = 250;
const MAX_FRAME_BYTES = 16 * 1024 * 1024;
const RETRY_MS = 250;
/** A client not ready this long after the burst started has failed. */
export const BURST_DEADLINE_MS = 5 * 60_000;
const RSS_INTERVAL_MS = 250;
const BASELINE_MS = 2_000;
/** The `--cold-under-load` visits each burst starts beside. */
export const BURST_VISITS_UNDER_LOAD: readonly number[] = [0, 10, 20];
/** The cold samples each burst starts beside, under `--tail`. */
export const BURST_VISITS_COLD: readonly number[] = [0, 1, 2];
const STARTED = '{"started":true}';

export interface BurstOptions {
  readonly clients: number;
  readonly start: BootstrapStart;
  readonly calquePid: number;
}

export interface BurstReport {
  readonly clients: number;
  readonly ready: number;
  /** By reason, as `503` or a validation message. */
  readonly failures: Readonly<Record<string, number>>;
  /** Refusals a client retried, by status. */
  readonly retried: Readonly<Record<string, number>>;
  /** From the burst's start to the last client ready, or null. */
  readonly allReadyMs: number | null;
  readonly planMs: Latency | null;
  readonly readyMs: Latency | null;
  readonly artifactBytes: Latency | null;
  readonly catchUpWireBytes: Latency | null;
  readonly catchUpDecodedBytes: Latency | null;
  readonly catchUpBatches: Latency | null;
  /** Batches that carried one transaction for more than one committed. */
  readonly foldedBatches: number;
  readonly calqueRss: {
    readonly baselineBytes: number | null;
    readonly peakBytes: number | null;
    readonly samples: number;
  };
}

interface ClientResult {
  readonly planMs: number;
  readonly readyMs: number;
  readonly artifactBytes: number;
  readonly catchUpWireBytes: number;
  readonly catchUpDecodedBytes: number;
  readonly batches: number;
  readonly folded: number;
}

/** The plan fields a first visit reads, from `renderBootstrap`'s HTML. */
export interface VisitPlan {
  readonly planId: string;
  readonly scopeToken: string;
  readonly generation: {
    readonly sourceEpoch: string;
    readonly publicationGeneration: bigint;
    readonly schemaGeneration: bigint;
    readonly authorizationGeneration: bigint;
    readonly authorizationScopeHash: Uint8Array;
  };
  readonly artifactUrl: string;
  readonly snapshotCursor: string;
  readonly tableIds: readonly string[];
  readonly endpoint: string;
  readonly fence: string;
  readonly maxBatchBytes: number;
}

/** The plan a first visit reads from the `calque-plan` element. */
export function visitPlan(html: string): {
  readonly clientInstanceId: string;
  readonly plan: VisitPlan;
} {
  const match =
    /<script type="application\/json" id="calque-plan">([^<]*)<\/script>/u.exec(
      html,
    );
  if (!match?.[1]) throw new Error("the bootstrap rendered no plan");
  const element = JSON.parse(match[1]) as {
    readonly clientInstanceId: string;
    readonly plan: string;
  };
  const plan = JSON.parse(element.plan) as {
    readonly planId: string;
    readonly source: {
      readonly sourceEpoch: string;
      readonly publicationGeneration: number;
      readonly schemaGeneration: number;
      readonly authorizationGeneration: number;
    };
    readonly authorization: {
      readonly scopeToken: string;
      readonly scopeHash: string;
    };
    readonly artifacts: readonly {
      readonly snapshotCursor: string;
      readonly tables: readonly string[];
      readonly selectedRepresentation: { readonly downloadUrl: string };
    }[];
    readonly changeStream: {
      readonly endpoint: string;
      readonly throughCursorInclusive: string;
      readonly maxBatchBytes: number;
    };
  };
  const [artifact, ...others] = plan.artifacts;
  if (!artifact || others.length > 0)
    throw new Error(
      `a first visit reads one artifact; the plan names ${String(plan.artifacts.length)}`,
    );
  return {
    clientInstanceId: element.clientInstanceId,
    plan: {
      planId: plan.planId,
      scopeToken: plan.authorization.scopeToken,
      generation: {
        sourceEpoch: plan.source.sourceEpoch,
        publicationGeneration: BigInt(plan.source.publicationGeneration),
        schemaGeneration: BigInt(plan.source.schemaGeneration),
        authorizationGeneration: BigInt(plan.source.authorizationGeneration),
        authorizationScopeHash: Buffer.from(
          plan.authorization.scopeHash.replace(/^sha256:/u, ""),
          "hex",
        ),
      },
      artifactUrl: artifact.selectedRepresentation.downloadUrl,
      snapshotCursor: artifact.snapshotCursor,
      tableIds: [...artifact.tables].sort(),
      endpoint: plan.changeStream.endpoint,
      fence: plan.changeStream.throughCursorInclusive,
      maxBatchBytes: plan.changeStream.maxBatchBytes,
    },
  };
}

/**
 * Runs one burst in a child process: `started` resolves as its clients start,
 * or as the process ends without starting them, and `report` with its report.
 */
export function runBurst(options: BurstOptions): {
  readonly started: Promise<void>;
  readonly report: Promise<BurstReport>;
} {
  const child = spawn(
    process.execPath,
    [
      "--max-old-space-size=8192",
      "--import",
      "./scripts/register.mjs",
      "scripts/bench-burst.ts",
    ],
    { cwd: root, stdio: ["pipe", "pipe", "inherit"] },
  );
  child.stdin.end(`${JSON.stringify(options)}\n`);
  let start: () => void = () => undefined;
  const started = new Promise<void>((resolve) => {
    start = resolve;
  });
  const exited = new Promise<number | null>((resolve) => {
    child.once("exit", (code) => {
      start();
      resolve(code);
    });
  });
  const report = (async () => {
    let read: BurstReport | null = null;
    for await (const line of createInterface({ input: child.stdout }))
      if (line === STARTED) start();
      else read = JSON.parse(line) as BurstReport;
    const code = await exited;
    if (read === null)
      throw new Error(
        `the burst's process exited ${String(code)} with no report`,
      );
    return read;
  })();
  return { started, report };
}

/** One burst beside a first visit, or why its harness failed. */
export interface BurstOutcome {
  /** `under load` or `cold`: the first visits it opened beside. */
  readonly beside: string;
  readonly visit: number;
  readonly report: BurstReport | null;
  readonly failure: string | null;
}

/**
 * The bursts a run opens beside the first visits `visits` names, each of
 * `clients` clients, all awaited and recorded by `settled`.
 */
export class Bursts {
  readonly #outcomes: Promise<BurstOutcome>[] = [];

  constructor(
    private readonly clients: number,
    private readonly beside: string,
    private readonly visits: readonly number[],
    private readonly options: () => Omit<BurstOptions, "clients">,
  ) {}

  /** Opens a burst beside first visit `visit`, once its clients start. */
  async beforeVisit(visit: number): Promise<void> {
    if (!this.visits.includes(visit)) return;
    log(
      `burst beside ${this.beside} ${String(visit)}: ${String(this.clients)} first visits`,
    );
    const failed = (error: unknown) => ({
      beside: this.beside,
      visit,
      report: null,
      failure: error instanceof Error ? error.message : String(error),
    });
    try {
      const { started, report } = runBurst({
        clients: this.clients,
        ...this.options(),
      });
      this.#outcomes.push(
        report.then(
          (read) => ({
            beside: this.beside,
            visit,
            report: read,
            failure: null,
          }),
          failed,
        ),
      );
      await started;
    } catch (error) {
      this.#outcomes.push(Promise.resolve(failed(error)));
    }
  }

  /** Every burst's outcome once it ends, each recorded and logged. */
  async settled(run: Run): Promise<BurstOutcome[]> {
    const outcomes = await Promise.all(this.#outcomes);
    for (const outcome of outcomes) {
      writeRecord(run, `burst-${String(outcome.visit)}`, {
        kind: "burst",
        ...outcome,
      });
      log(burstLine(outcome));
    }
    return outcomes;
  }
}

function burstLine(outcome: BurstOutcome): string {
  const { report } = outcome;
  const name = `burst beside ${outcome.beside} ${String(outcome.visit)}`;
  if (report === null) return `${name} failed: ${outcome.failure ?? "?"}`;
  const mib = (bytes: number | null) =>
    bytes === null ? "-" : `${(bytes / 2 ** 20).toFixed(0)} MiB`;
  const failures = Object.entries(report.failures)
    .map(([reason, count]) => `${reason} x${String(count)}`)
    .join(", ");
  return `${name}: ${String(report.ready)} of ${String(report.clients)} ready${report.allReadyMs === null ? "" : ` in ${(report.allReadyMs / 1_000).toFixed(1)} s`}, ready p50 ${report.readyMs === null ? "-" : `${report.readyMs.p50.toFixed(0)} ms`}, catch-up p50 ${report.catchUpWireBytes === null ? "-" : String(report.catchUpWireBytes.p50)} bytes on the wire, ${String(report.foldedBatches)} folded batches; calque ${mib(report.calqueRss.baselineBytes)} before, peak ${mib(report.calqueRss.peakBytes)}${failures === "" ? "" : `; failed: ${failures}`}`;
}

type Protocol = {
  readonly change: {
    readonly ChangeRequestSchema: unknown;
    readonly CursorSchema: unknown;
    readonly TableSubscriptionSchema: unknown;
    readonly ChangeStreamFrameSchema: unknown;
  };
  readonly ChangeBatchSplitter: new (
    maxBatchBytes: number,
    maxFramePayloadBytes?: number,
  ) => { push(chunk: Uint8Array): Uint8Array[] };
  readonly decodeReceivedChangeFrames: (
    bytes: Uint8Array,
    maxPayloadBytes?: number,
  ) => readonly { readonly frame: unknown; readonly body: Uint8Array }[];
  readonly ChangeStreamState: new (expectation: object) => {
    accept(
      frame: unknown,
      body?: Uint8Array,
    ): Promise<
      | {
          readonly throughCursorInclusive: Uint8Array;
          readonly relevantTransactionCount: bigint;
          readonly reachedRequestedFence: boolean;
        }
      | undefined
    >;
  };
};
type Protobuf = {
  create(schema: unknown, init?: Record<string, unknown>): unknown;
  toBinary(schema: unknown, message: unknown): Uint8Array<ArrayBuffer>;
  fromBinary(
    schema: unknown,
    bytes: Uint8Array,
  ): { readonly body: { readonly case?: string; readonly value?: unknown } };
};
type RenderBootstrap = (
  start: BootstrapStart,
  options: {
    readonly acceptEncoding: string;
    readonly fetch: typeof fetch;
    readonly signal?: AbortSignal;
  },
) => Promise<string>;

const encoder = new TextEncoder();
const delay = (ms: number) =>
  new Promise<void>((resolve) => setTimeout(resolve, ms));

async function loadModules(): Promise<{
  renderBootstrap: RenderBootstrap;
  protocol: Protocol;
  protobuf: Protobuf;
}> {
  const protocolRoot = join(root, "client/packages/protocol");
  const { renderBootstrap } = (await import(
    pathToFileURL(
      join(root, "client/packages/client/dist/bootstrap-render-entry.js"),
    ).href
  )) as { renderBootstrap: RenderBootstrap };
  const protocol = (await import(
    pathToFileURL(join(protocolRoot, "dist/index.js")).href
  )) as Protocol;
  const protobuf = (await import(
    pathToFileURL(
      createRequire(join(protocolRoot, "package.json")).resolve(
        "@bufbuild/protobuf",
      ),
    ).href
  )) as Protobuf;
  return { renderBootstrap, protocol, protobuf };
}

/** A POST or GET on loopback, its body not decoded by the transport. */
function send(
  url: string,
  init: {
    readonly method: "GET" | "POST";
    readonly headers: Record<string, string>;
    readonly body?: Uint8Array;
    readonly signal: AbortSignal;
  },
): Promise<IncomingMessage> {
  return new Promise((resolve, reject) => {
    const request = httpRequest(
      url,
      { method: init.method, headers: init.headers, signal: init.signal },
      resolve,
    );
    request.on("error", reject);
    request.end(init.body);
  });
}

async function readAll(response: IncomingMessage): Promise<Buffer> {
  const chunks: Buffer[] = [];
  for await (const chunk of response) chunks.push(chunk as Buffer);
  return Buffer.concat(chunks);
}

async function drained(response: IncomingMessage): Promise<string> {
  return (await readAll(response)).toString("utf8").slice(0, 200);
}

/** The message of the stream error a refused change request ends on. */
function refusalMessage(
  bytes: Uint8Array,
  protocol: Protocol,
  protobuf: Protobuf,
): string {
  try {
    const frame = protobuf.fromBinary(
      protocol.change.ChangeStreamFrameSchema,
      lastFramePayload(bytes),
    );
    return frame.body.case === "streamError"
      ? ` ${(frame.body.value as { readonly message: string }).message}`
      : "";
  } catch {
    return "";
  }
}

class Refused extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(`${String(status)}${message}`);
  }
}

async function downloadArtifact(
  url: string,
  base: string,
  signal: AbortSignal,
): Promise<number> {
  for (;;) {
    const response = await send(onOrigin(url, base), {
      method: "GET",
      headers: { "accept-encoding": BROWSER_ACCEPT_ENCODING },
      signal,
    });
    if (response.statusCode === 503) {
      await drained(response);
      await delay(RETRY_MS);
      continue;
    }
    if (response.statusCode !== 200)
      throw new Error(
        `the artifact answered ${String(response.statusCode)} ${await drained(response)}`,
      );
    let bytes = 0;
    for await (const chunk of response) bytes += (chunk as Buffer).byteLength;
    return bytes;
  }
}

/** Catches up from the plan's cut to its fence, checking every batch. */
async function catchUp(
  plan: VisitPlan,
  clientInstanceId: string,
  deviceId: string,
  base: string,
  protocol: Protocol,
  protobuf: Protobuf,
  retried: Map<string, number>,
  signal: AbortSignal,
): Promise<{ wire: number; decoded: number; batches: number; folded: number }> {
  const { change } = protocol;
  const { create, toBinary } = protobuf;
  const snapshotCursor = encoder.encode(plan.snapshotCursor);
  const fence = encoder.encode(plan.fence);
  let cursor = snapshotCursor;
  let wire = 0;
  let decoded = 0;
  let batches = 0;
  let folded = 0;
  for (;;) {
    const body = toBinary(
      change.ChangeRequestSchema,
      create(change.ChangeRequestSchema, {
        protocolVersion: 1,
        planId: plan.planId,
        fromCursorExclusive: create(change.CursorSchema, { token: cursor }),
        throughCursorInclusive: create(change.CursorSchema, { token: fence }),
        tables: plan.tableIds.map((tableId) =>
          create(change.TableSubscriptionSchema, {
            tableId,
            shardSnapshotCursor: create(change.CursorSchema, {
              token: snapshotCursor,
            }),
          }),
        ),
        authorizationScopeToken: encoder.encode(plan.scopeToken),
        maxBatchBytes: BigInt(plan.maxBatchBytes),
        maxTransactions: MAX_BATCH_TRANSACTIONS,
        longPollTimeoutMs: CATCH_UP_WAIT_MS,
        clientInstanceId,
        deviceId,
        acceptTransactionFragmentation: true,
        acceptRevocationBarrier: false,
        acceptCompactedBatches: true,
        pendingMutationIds: [],
        stream: true,
      }),
    );
    const response = await send(onOrigin(plan.endpoint, base), {
      method: "POST",
      headers: {
        "content-type": CHANGE_MEDIA_TYPE,
        accept: CHANGE_MEDIA_TYPE,
        "accept-encoding": BROWSER_ACCEPT_ENCODING,
      },
      body,
      signal,
    });
    if (response.statusCode === 503 || response.statusCode === 429) {
      const reason = String(response.statusCode);
      retried.set(reason, (retried.get(reason) ?? 0) + 1);
      await drained(response);
      await delay(RETRY_MS);
      continue;
    }
    if (response.statusCode !== 200)
      throw new Refused(
        response.statusCode ?? 0,
        refusalMessage(await readAll(response), protocol, protobuf),
      );
    const encoding = response.headers["content-encoding"];
    if (
      encoding !== undefined &&
      encoding !== "identity" &&
      encoding !== "zstd"
    )
      throw new Error(`the catch-up came as ${encoding}`);
    let wireThis = 0;
    const counted = response.pipe(
      new Transform({
        transform(chunk: Buffer, _encoding, done) {
          wireThis += chunk.byteLength;
          done(null, chunk);
        },
      }),
    );
    const stream =
      encoding === "zstd" ? counted.pipe(createZstdDecompress()) : counted;
    const splitter = new protocol.ChangeBatchSplitter(
      plan.maxBatchBytes,
      MAX_FRAME_BYTES,
    );
    let reached = false;
    for await (const chunk of stream) {
      for (const batch of splitter.push(chunk as Uint8Array)) {
        decoded += batch.byteLength;
        batches += 1;
        const state = new protocol.ChangeStreamState({
          planId: plan.planId,
          fromCursorExclusive: cursor,
          requestedFence: fence,
          tableStarts: plan.tableIds.map((tableId) => ({
            tableId,
            snapshotCursor,
          })),
          generation: plan.generation,
        });
        let completed: Awaited<ReturnType<typeof state.accept>>;
        for (const {
          frame,
          body: received,
        } of protocol.decodeReceivedChangeFrames(batch, MAX_FRAME_BYTES))
          completed = (await state.accept(frame, received)) ?? completed;
        if (!completed) throw new Error("a catch-up batch did not end");
        cursor = completed.throughCursorInclusive.slice();
        if (completed.relevantTransactionCount === 1n) folded += 1;
        if (completed.reachedRequestedFence) reached = true;
      }
      if (reached) break;
    }
    response.destroy();
    wire += wireThis;
    if (reached) return { wire, decoded, batches, folded };
  }
}

function calqueRss(pid: number): Promise<number | null> {
  return new Promise((resolve) => {
    execFile("ps", ["-o", "rss=", "-p", String(pid)], (error, stdout) => {
      const kib = Number(stdout.trim());
      resolve(error || !Number.isFinite(kib) || kib <= 0 ? null : kib * 1024);
    });
  });
}

async function main(): Promise<void> {
  const lines = createInterface({ input: process.stdin });
  let input = "";
  for await (const line of lines) {
    input = line;
    break;
  }
  const options = JSON.parse(input) as BurstOptions;
  const { renderBootstrap, protocol, protobuf } = await loadModules();
  const rss: number[] = [];
  let sampling = true;
  const sampler = (async () => {
    while (sampling) {
      const bytes = await calqueRss(options.calquePid);
      if (bytes !== null) rss.push(bytes);
      await delay(RSS_INTERVAL_MS);
    }
  })();
  await delay(BASELINE_MS);
  const baseline = rss.length > 0 ? Math.max(...rss) : null;
  const burstSamplesFrom = rss.length;
  process.stdout.write(`${STARTED}\n`);
  const startedAt = performance.now();
  const signal = AbortSignal.timeout(BURST_DEADLINE_MS);
  const failures = new Map<string, number>();
  const retried = new Map<string, number>();
  const fail = (reason: string) =>
    failures.set(reason, (failures.get(reason) ?? 0) + 1);
  const base = options.start.endpoint;
  const visit = async (k: number): Promise<ClientResult | null> => {
    // The plan is bound to the device that asked for it.
    const deviceId = `bench-burst-device-${String(k)}`;
    try {
      const html = await renderBootstrap(
        { ...options.start, deviceId },
        {
          acceptEncoding: BROWSER_ACCEPT_ENCODING,
          fetch,
          signal,
        },
      );
      const planMs = performance.now() - startedAt;
      const { clientInstanceId, plan } = visitPlan(html);
      const [artifactBytes, caughtUp] = await Promise.all([
        downloadArtifact(plan.artifactUrl, base, signal),
        catchUp(
          plan,
          clientInstanceId,
          deviceId,
          base,
          protocol,
          protobuf,
          retried,
          signal,
        ),
      ]);
      const readyMs = performance.now() - startedAt;
      return {
        planMs,
        readyMs,
        artifactBytes,
        catchUpWireBytes: caughtUp.wire,
        catchUpDecodedBytes: caughtUp.decoded,
        batches: caughtUp.batches,
        folded: caughtUp.folded,
      };
    } catch (error) {
      fail(
        signal.aborted
          ? `not ready within ${String(BURST_DEADLINE_MS / 1_000)} s`
          : error instanceof Refused
            ? `refused ${error.message}`
            : error instanceof Error
              ? error.message.slice(0, 160)
              : String(error),
      );
      return null;
    }
  };
  const results = (
    await Promise.all(
      Array.from({ length: options.clients }, (_, k) => visit(k)),
    )
  ).filter((result): result is ClientResult => result !== null);
  const allReadyMs =
    results.length === options.clients
      ? Math.max(...results.map((result) => result.readyMs))
      : null;
  sampling = false;
  await sampler;
  const during = rss.slice(burstSamplesFrom);
  const report: BurstReport = {
    clients: options.clients,
    ready: results.length,
    failures: Object.fromEntries(failures),
    retried: Object.fromEntries(retried),
    allReadyMs,
    planMs: latency(results.map((result) => result.planMs)),
    readyMs: latency(results.map((result) => result.readyMs)),
    artifactBytes: latency(results.map((result) => result.artifactBytes)),
    catchUpWireBytes: latency(results.map((result) => result.catchUpWireBytes)),
    catchUpDecodedBytes: latency(
      results.map((result) => result.catchUpDecodedBytes),
    ),
    catchUpBatches: latency(results.map((result) => result.batches)),
    foldedBatches: results.reduce((sum, result) => sum + result.folded, 0),
    calqueRss: {
      baselineBytes: baseline,
      peakBytes: during.length > 0 ? Math.max(...during) : null,
      samples: during.length,
    },
  };
  process.stdout.write(`${JSON.stringify(report)}\n`);
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  main().catch((error: unknown) => {
    console.error(error);
    process.exit(1);
  });
}
