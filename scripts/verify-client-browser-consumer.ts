/// <reference lib="dom" />
// The callbacks below are serialised and evaluated in a browser, where
// `Worker` and `WorkerOptions` are in scope.
import { createServer } from "node:http";
import { createRequire } from "node:module";
import { readFileSync, statSync } from "node:fs";
import { dirname, extname, join, normalize, resolve, sep } from "node:path";
import { fileURLToPath } from "node:url";

import { BOOTSTRAP_START_SCRIPT } from "../client/packages/client/src/bootstrap-start-script.ts";
import { hasherCount } from "../client/packages/worker/src/columnar-hashers.ts";
import {
  consumerEvidenceFault,
  type ConsumerResult,
  type WorkerTrace,
} from "./lib/browser-consumer-evidence.ts";
import {
  ARTIFACT_ENCODINGS,
  buildColumnarConsumerFixture,
  type ArtifactEncoding,
  type ColumnarConsumerFixture,
} from "./lib/columnar-consumer-fixture.ts";

declare global {
  // `var` because `let`/`const` do not reach `globalThis`. These two are the
  // contract between this gate and
  // `client/packages/client/tests/browser-consumer`.
  var __calqueWorkerTrace: WorkerTrace | undefined;
  var __calqueConsumerResult: ConsumerResult | undefined;
}

const root = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const clientRoot = join(root, "client/packages/client");
const output = join(root, "target/client-browser-consumer");
const requireFromClient = createRequire(join(clientRoot, "package.json"));
// The client package's own Playwright, so this gate runs the browser the
// client tests were written against.
const { chromium } = requireFromClient(
  "playwright",
) as typeof import("playwright");
const pageErrors: string[] = [];
/**
 * The direct-columnar bootstrap the page activates against, minted once the
 * server listens, because the plan names absolute URLs and the port is only
 * known after `listen`.
 */
let fixture: ColumnarConsumerFixture;
/** The representation the next bootstrap answer selects. */
let selectedEncoding: ArtifactEncoding = "identity";
/** Artifact requests the server has received. */
let artifactRequests = 0;
/** Set while the page's own script waits for an artifact request. */
let artifactAsked: PromiseWithResolvers<void> | undefined;
/** Held change long-polls, released when the gate tears the server down. */
const heldChangePolls = new Set<import("node:http").ServerResponse>();
const server = createServer((request, response) => {
  try {
    const url = new URL(request.url ?? "/", "http://localhost");
    const pathname = url.pathname;
    if (pathname === "/v1/bootstrap") {
      const body = JSON.stringify(fixture.planFor(selectedEncoding));
      response.writeHead(200, {
        "content-type": "application/json",
        "content-length": String(Buffer.byteLength(body)),
        "cache-control": "no-store",
      });
      response.end(body);
      return;
    }
    if (pathname === "/__calque/descriptor.json") {
      const body = JSON.stringify(fixture.descriptor);
      response.writeHead(200, {
        "content-type": "application/json",
        "content-length": String(Buffer.byteLength(body)),
        "cache-control": "no-store",
      });
      response.end(body);
      return;
    }
    const artifactMatch =
      /^\/__calque\/artifact\/(identity|zstd|brotli-large-window)$/.exec(
        pathname,
      );
    if (artifactMatch) {
      artifactRequests += 1;
      artifactAsked?.resolve();
      const encoding = artifactMatch[1] as ArtifactEncoding;
      const bytes = fixture.bodies[encoding];
      response.writeHead(200, {
        "content-type": "application/vnd.calque.direct-columnar.v4",
        "content-length": String(bytes.byteLength),
        "cache-control": "no-store",
        // Chromium decodes zstd natively. The transport requires a body the
        // client decodes itself, and identity, to carry no header at all.
        ...(encoding === "zstd" ? { "content-encoding": encoding } : {}),
      });
      response.end(bytes);
      return;
    }
    if (pathname === "/__calque/change") {
      // A long poll with nothing to report, never answered: the client aborts
      // it on reset and on close, and the rest are released when the server
      // closes.
      heldChangePolls.add(response);
      request.on("close", () => heldChangePolls.delete(response));
      return;
    }
    if (pathname === "/started") {
      const page = readFileSync(join(output, "index.html"), "utf8");
      response.writeHead(200, { "content-type": contentType(".html") });
      response.end(page.replace("<head>", () => `<head>${starterHead()}`));
      return;
    }
    const relative = pathname === "/" ? "index.html" : pathname.slice(1);
    const path = normalize(join(output, relative));
    if (path !== output && !path.startsWith(output + sep)) {
      response.writeHead(403).end();
      return;
    }
    const stats = statSync(path);
    if (!stats.isFile()) throw new Error("not a file");
    const send = () => {
      response.writeHead(200, {
        "content-type": contentType(extname(path)),
        "cache-control": "no-store",
      });
      response.end(readFileSync(path));
    };
    if (artifactAsked && pathname.startsWith("/assets/index-"))
      void artifactAsked.promise.then(send);
    else send();
  } catch {
    response.writeHead(404).end();
  }
});

await new Promise<void>((resolveListen, rejectListen) => {
  server.once("error", rejectListen);
  server.listen(0, "127.0.0.1", resolveListen);
});
const address = server.address();
if (!address || typeof address === "string") {
  throw new Error("browser consumer server has no TCP address");
}
fixture = await buildColumnarConsumerFixture(
  `http://127.0.0.1:${String(address.port)}`,
);
let browser: import("playwright").Browser | undefined;
/** The hashers one activation spawned in this browser. */
let hashersPerLoad = 0;
try {
  browser = await chromium.launch({ headless: true });
  const page = await browser.newPage();
  page.on("pageerror", (error: Error) => pageErrors.push(String(error)));
  await page.addInitScript(() => {
    const NativeWorker = globalThis.Worker;
    const trace: WorkerTrace = { created: [], terminated: 0 };
    Object.defineProperty(globalThis, "__calqueWorkerTrace", {
      configurable: true,
      value: trace,
    });
    globalThis.Worker = class TracedApplicationWorker extends NativeWorker {
      constructor(url: string | URL, options?: WorkerOptions) {
        super(url, options);
        trace.created.push({
          name: options?.name ?? null,
          type: options?.type ?? null,
          url: String(url),
        });
      }

      terminate() {
        trace.terminated += 1;
        return super.terminate();
      }
    };
  });
  // The production client activates a real artifact once per encoding the
  // transport profile advertises.
  for (const encoding of ARTIFACT_ENCODINGS) {
    selectedEncoding = encoding;
    await page.goto(`http://127.0.0.1:${address.port}/?encoding=${encoding}`, {
      waitUntil: "load",
    });
    await page.waitForFunction(
      () => Object.hasOwn(globalThis, "__calqueConsumerResult"),
      undefined,
      { timeout: 60_000 },
    );
    const evidence = await page.evaluate(() => ({
      result: globalThis.__calqueConsumerResult,
      trace: globalThis.__calqueWorkerTrace,
      threads: globalThis.navigator.hardwareConcurrency,
    }));
    const fault = consumerEvidenceFault(encoding, evidence, pageErrors);
    if (fault !== undefined) throw new Error(fault);
    hashersPerLoad = hasherCount(evidence.threads);
  }
  // Chromium reports a worker script whose request the network cut as a bare
  // `error` event at the worker, and the decoder answers that its module did
  // not load; the load starts over with new workers.
  for (const [script, encoding] of [
    ["columnar-browser-worker-entry", "identity"],
    ["columnar-browser-hasher-entry", "identity"],
    ["brotli-decoder", "brotli-large-window"],
  ] as const) {
    selectedEncoding = encoding;
    const requests = `**/${script}*`;
    let asked = 0;
    // Cut in the browser: Chromium itself sends a request again when a kept
    // connection drops under it, so a cut at the server may not reach the page.
    // The route stays until the page is done, because Playwright loses a
    // request the page makes while a route is being removed.
    await page.route(requests, async (route) => {
      asked += 1;
      if (asked === 1) await route.abort("connectionreset");
      else await route.continue();
    });
    await page.goto(`http://127.0.0.1:${address.port}/?cut=${script}`, {
      waitUntil: "load",
    });
    await page.waitForFunction(
      () => Object.hasOwn(globalThis, "__calqueConsumerResult"),
      undefined,
      { timeout: 60_000 },
    );
    const { result, replans } = await page.evaluate(() => ({
      result: globalThis.__calqueConsumerResult,
      replans: performance.getEntriesByName("calque:artifact:replan").length,
    }));
    await page.unroute(requests);
    if (!result?.ok || replans !== 1)
      throw new Error(
        `a load whose ${script} request was cut did not start over once: ${JSON.stringify({ result, replans, asked })}`,
      );
  }
  // The starter in the page's head asks for the artifact before the page's
  // script has loaded, and the session takes that download.
  selectedEncoding = "zstd";
  artifactAsked = Promise.withResolvers();
  artifactRequests = 0;
  await page.goto(`http://127.0.0.1:${address.port}/started`);
  await page.waitForFunction(
    () => Object.hasOwn(globalThis, "__calqueConsumerResult"),
    undefined,
    { timeout: 60_000 },
  );
  const started = await page.evaluate(() => ({
    result: globalThis.__calqueConsumerResult,
    adopted: performance.getEntriesByName("calque:bootstrap:adopted").length,
  }));
  // The page loads, resets and loads again: one request for each load.
  if (!started.result?.ok || started.adopted !== 1 || artifactRequests !== 2)
    throw new Error(
      `a started page did not download each load's artifact once: ${JSON.stringify({ ...started, artifactRequests })}`,
    );
  process.stdout.write(
    [
      "Client browser consumer started page: PASS (artifact requested before the page's script, and once a load)",
      "Client browser consumer lifecycle: PASS (create -> ready -> reset -> ready -> close, x2)",
      "Client browser consumer native artifact decode: PASS (identity, zstd)",
      "Client browser consumer cut worker script: PASS (engine, hasher, decoder module; each load started over once)",
      "Client browser consumer collection-less schema refusal: PASS (createSyncClient throws a TypeError)",
      `Client browser consumer worker ownership: PASS (2 generations, 2 owned engine workers and ${String(2 * hashersPerLoad)} hashers terminated, x2)`,
      `Client browser consumer verification: PASS (2 representations; create -> ready -> reset -> ready -> close; ${String(2 + 2 * hashersPerLoad)} owned workers terminated each)`,
      "",
    ].join("\n"),
  );
} finally {
  await browser?.close();
  for (const held of heldChangePolls) held.destroy();
  heldChangePolls.clear();
  await new Promise<void>((resolveClose, rejectClose) =>
    server.close((error) => (error ? rejectClose(error) : resolveClose())),
  );
}

/** What a backend and the page's build put in the head of a started page. */
function starterHead(): string {
  const { requiredTables } = fixture.planFor("identity");
  const json = (id: string, value: unknown) =>
    `<script type="application/json" id="${id}">${JSON.stringify(value)}</script>`;
  return [
    json("calque-connection", { endpoint: "/", bearerToken: "example" }),
    json("calque-bootstrap", {
      requiredTables,
      memoryBudgetBytes: 256 * 1024 * 1024,
      deviceId: "browser-consumer",
    }),
    `<script type="module">${BOOTSTRAP_START_SCRIPT}</script>`,
  ].join("");
}

function contentType(extension: string): string {
  switch (extension) {
    case ".html":
      return "text/html; charset=utf-8";
    case ".js":
      return "text/javascript; charset=utf-8";
    default:
      return "application/octet-stream";
  }
}
