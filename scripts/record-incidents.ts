#!/usr/bin/env node
/// <reference lib="dom" />
/**
 * `pnpm record:incidents`: regenerates `docs/assets/calque-incidents-100k.gif`,
 * the README's recording of the incident console at 100k rows.
 *
 * It runs `scripts/incidents.ts --no-open --fresh --dataset readable` on free
 * ports, then drives `/showcase/?record=1` in headless Chromium in a fresh
 * context with an empty HTTP cache and the benchmark's emulated 100 Mbit/s
 * link with 30 ms of latency:
 *   1. Cold load of 100,007 rows to a complete paint.
 *   2. Client-side filtering across 80,000 events (Error -> Fatal -> Error).
 *   3. Optimistic issue resolution confirmed by PostgreSQL.
 *   4. External PostgreSQL `psql` transaction streaming live to the browser.
 *
 * Every timing shown on screen is measured live during the recording.
 * Pass `--mp4 <path>` to also emit a 30 fps H.264 MP4 from the same frames.
 *
 * Usage:
 *   node --import ./scripts/register.mjs scripts/record-incidents.ts [--mp4 out.mp4]
 */
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import {
  mkdirSync,
  mkdtempSync,
  renameSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import pg from "pg";
import type { Page } from "playwright";

import {
  appendBounded,
  delay,
  exitWithin,
  launchDemoBrowser,
} from "./demo-process.ts";
import { DEVELOPMENT_SOURCE_ROLE } from "./demo.ts";
import { announcedUrl } from "./incidents-e2e.ts";
import { CUT_ROWS, incidentsComposeEnvironment } from "./incidents.ts";
import { reservedPort } from "./lib/ports.ts";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const OUTPUT = join(root, "docs/assets/calque-incidents-100k.gif");

function parseMp4Output(argv: readonly string[]): string | undefined {
  const index = argv.indexOf("--mp4");
  if (index !== -1 && argv[index + 1]) return resolve(argv[index + 1]!);
  return process.env.CALQUE_RECORD_MP4
    ? resolve(process.env.CALQUE_RECORD_MP4)
    : undefined;
}

const MP4_OUTPUT = parseMp4Output(process.argv.slice(2));

/** Exact 16:9 viewport sized so 12-13px UI fonts stay sharp at GitHub README width. */
const VIEWPORT = { width: 960, height: 540 } as const;
const GIF_FPS = 15;
const MP4_FPS = 30;
/** The benchmark's emulated link, `pnpm bench`'s default `--network 100/30`. */
const NETWORK = { megabitsPerSecond: 100, latencyMs: 30 } as const;

/**
 * One real transaction committed from an external PostgreSQL session: 3 distinct
 * error events across 3 different services.
 */
const SOURCE_INSERT = `WITH targets(n, slug, msg) AS (
  VALUES
    (1, 'payments-eu',     'POST /hooks/stripe timed out after 3000ms'),
    (2, 'checkout-api-eu', 'upstream pricing-engine returned 502'),
    (3, 'auth-gateway-eu', 'JWKS refresh failed: connection reset')
),
picked AS (
  SELECT t.n, t.msg, e.organization_id, e.project_id, e.issue_id, e.payload
  FROM targets t
  JOIN incidents.projects p ON p.slug = t.slug AND NOT p.is_sentinel
  JOIN LATERAL (
    SELECT organization_id, project_id, issue_id, payload
    FROM incidents.events
    WHERE project_id = p.id AND NOT is_sentinel
    ORDER BY id LIMIT 1
  ) e ON true
)
INSERT INTO incidents.events
  (id, organization_id, project_id, issue_id, level, message, occurred_at,
   payload, bench_index, is_sentinel)
SELECT 900000000 + n, organization_id, project_id, issue_id, 'error', msg,
       now() + ((4 - n) * interval '1 second'),
       payload, 900000000 + n, false
FROM picked`;

interface TerminalLine {
  readonly prompt?: string;
  readonly kw?: string;
  readonly rest?: string;
  readonly comment?: string;
}

const TERMINAL_LINES: readonly TerminalLine[] = [
  { prompt: "pg=> ", kw: "BEGIN", rest: ";" },
  { prompt: "pg=> ", kw: "INSERT INTO ", rest: "incidents.events" },
  { comment: "  -- payments-eu   stripe timeout" },
  { comment: "  -- checkout-api  pricing 502" },
  { comment: "  -- auth-gateway  JWKS conn reset" },
  { prompt: "pg=> ", kw: "COMMIT", rest: ";" },
];

const [uiPort, serverPort, postgresPort] = await Promise.all([
  reservedPort(),
  reservedPort(),
  reservedPort(),
]);
const environment: NodeJS.ProcessEnv = {
  ...process.env,
  CALQUE_INCIDENTS_POSTGRES_PORT: String(postgresPort),
  CALQUE_INCIDENTS_PORT: String(serverPort),
  CALQUE_INCIDENTS_UI_PORT: String(uiPort),
};

// The recorded transaction commits to the source, so each run starts fresh.
spawnSync("docker", ["compose", "down", "--volumes"], {
  cwd: root,
  env: incidentsComposeEnvironment(environment, postgresPort),
  stdio: "ignore",
});

const launcher = spawn(
  "node",
  [
    "--import",
    "./scripts/register.mjs",
    "scripts/incidents.ts",
    "--no-open",
    "--fresh",
    "--dataset",
    "readable",
  ],
  { cwd: root, env: environment, stdio: ["ignore", "pipe", "pipe"] },
);
let launcherOutput = "";
for (const stream of [launcher.stdout, launcher.stderr]) {
  stream.setEncoding("utf8");
  stream.on("data", (chunk: string) => {
    launcherOutput = appendBounded(launcherOutput, chunk);
  });
}
const launcherExited = new Promise<void>((resolveExit) =>
  launcher.once("exit", () => resolveExit()),
);

const frames = mkdtempSync(join(tmpdir(), "calque-record-"));
try {
  const url = await waitForPage();
  const painted = await record(url);
  encodeGif(painted);
  if (MP4_OUTPUT) encodeMp4(painted, MP4_OUTPUT);
  report();
} finally {
  if (launcher.exitCode === null && launcher.signalCode === null)
    launcher.kill("SIGINT");
  if (!(await exitWithin(launcherExited, 30_000))) launcher.kill("SIGKILL");
  rmSync(frames, { recursive: true, force: true });
}

async function waitForPage(): Promise<string> {
  const deadline = Date.now() + 30 * 60_000;
  while (Date.now() < deadline) {
    const url = announcedUrl(launcherOutput);
    if (url) return url;
    const state = await Promise.race([
      launcherExited.then(() => "exited"),
      delay(250).then(() => "waiting"),
    ]);
    if (state === "exited")
      throw new Error(`pnpm incidents exited early:\n${launcherOutput}`);
  }
  throw new Error(
    `pnpm incidents was not ready in 30 minutes:\n${launcherOutput}`,
  );
}

async function openSourceClient(): Promise<pg.Client> {
  const client = new pg.Client({
    host: "127.0.0.1",
    port: postgresPort,
    user: DEVELOPMENT_SOURCE_ROLE,
    password: DEVELOPMENT_SOURCE_ROLE,
    database: "calque_dev",
  });
  await client.connect();
  return client;
}

/** A painted frame: its PNG under `frames`, and when Chromium painted it. */
interface Frame {
  readonly file: string;
  readonly seconds: number;
}

async function moveAndClick(page: Page, selector: string): Promise<void> {
  const box = await page.locator(selector).boundingBox();
  assert(box, `target not visible: ${selector}`);
  const x = Math.round(box.x + box.width * 0.52);
  const y = Math.round(box.y + box.height * 0.56);
  await page.evaluate(([cx, cy]) => window.__recording?.moveCursor(cx, cy), [
    x,
    y,
  ] as const);
  await delay(440);
  await page.evaluate(([cx, cy]) => window.__recording?.clickRipple(cx, cy), [
    x,
    y,
  ] as const);
  await page.click(selector);
  await delay(120);
}

async function readElapsedMs(page: Page): Promise<number> {
  await page.waitForSelector(".elapsed");
  return await page
    .locator(".elapsed")
    .getAttribute("data-ms")
    .then((value) => Number(value ?? "1"));
}

async function record(url: string): Promise<readonly Frame[]> {
  const [browser, pgClient] = await Promise.all([
    launchDemoBrowser(),
    openSourceClient(),
  ]);
  try {
    const context = await browser.newContext({ viewport: VIEWPORT });
    await context.addInitScript(mountOverlay);
    const page = await context.newPage();
    const errors: string[] = [];
    page.on("pageerror", (error) => errors.push(String(error)));

    const shaping = await context.newCDPSession(page);
    const bytesPerSecond = (NETWORK.megabitsPerSecond * 1_000_000) / 8;
    await shaping.send("Network.enable");
    await shaping.send("Network.emulateNetworkConditions", {
      offline: false,
      latency: NETWORK.latencyMs,
      downloadThroughput: bytesPerSecond,
      uploadThroughput: bytesPerSecond,
    });

    const painted: Frame[] = [];
    shaping.on("Page.screencastFrame", (frame) => {
      const file = `${String(painted.length).padStart(5, "0")}.png`;
      writeFileSync(join(frames, file), Buffer.from(frame.data, "base64"));
      painted.push({ file, seconds: frame.metadata.timestamp ?? 0 });
      void shaping.send("Page.screencastFrameAck", {
        sessionId: frame.sessionId,
      });
    });

    // Beat 1: Cold load of 100,007 rows from an empty cache over 100 Mbit/s.
    await page.goto(new URL("showcase/?record=1", url).href, {
      waitUntil: "commit",
    });
    await shaping.send("Page.startScreencast", {
      format: "png",
      everyNthFrame: 1,
    });
    await page.waitForFunction(
      () => document.documentElement.dataset.loadMs !== undefined,
      undefined,
      { timeout: 120_000 },
    );
    await delay(1450);

    // Beat 2: Instant client-side filtering across 80,000 events (Error -> Fatal -> Error).
    await page.evaluate(() => window.__recording?.setStep(2));
    await moveAndClick(page, "button[data-level=error]");
    const errorMs = await readElapsedMs(page);
    await page.evaluate(
      (ms) => window.__recording?.setStep(2, `2. Query 80k · ${ms}ms`),
      errorMs,
    );
    await delay(950);

    await moveAndClick(page, "button[data-level=fatal]");
    await page.waitForFunction(
      () =>
        document
          .querySelector("button[data-level=fatal]")
          ?.getAttribute("aria-pressed") === "true",
    );
    const fatalMs = await readElapsedMs(page);
    await page.evaluate(
      (ms) => window.__recording?.setStep(2, `2. Query 80k · ${ms}ms`),
      fatalMs,
    );
    await delay(750);

    await moveAndClick(page, "button[data-level=error]");
    await page.waitForFunction(
      () =>
        document
          .querySelector("button[data-level=error]")
          ?.getAttribute("aria-pressed") === "true",
    );
    const errorBackMs = await readElapsedMs(page);
    await page.evaluate(
      (ms) => window.__recording?.setStep(2, `2. Query 80k · ${ms}ms`),
      errorBackMs,
    );
    await delay(550);

    // Beat 3: Optimistic write on the pinned incident, confirmed by PostgreSQL.
    await page.evaluate(() => window.__recording?.setStep(3));
    await moveAndClick(page, "button[data-action=resolve]");
    await page.waitForSelector(".confirmed", { timeout: 30_000 });
    const confirmMs = await page
      .locator(".confirmed")
      .getAttribute("data-ms")
      .then((value) => Number(value ?? "1"));
    await page.evaluate(
      (ms) => window.__recording?.setStep(3, `3. Write · ${ms}ms`),
      confirmMs,
    );
    await delay(1350);
    await page.evaluate(() => window.__recording?.hideCursor());
    await delay(180);

    // Beat 4: External PostgreSQL commit streaming live via logical WAL.
    const errorsBefore = await eventTotal(page);
    await page.evaluate(() => {
      window.__recording?.setStep(4);
      window.__recording?.setFocus("terminal");
    });
    await delay(220);
    await page.evaluate(
      (lines) => window.__recording?.typeTerminal(lines),
      TERMINAL_LINES,
    );

    await pgClient.query("BEGIN");
    const inserted = await pgClient.query(SOURCE_INSERT);
    const added = inserted.rowCount ?? 3;
    const commitStart = performance.now();
    await pgClient.query("COMMIT");

    await page.evaluate(
      (lines) => window.__recording?.printTerminal(lines),
      ["BEGIN", `INSERT 0 ${added}`, "COMMIT"],
    );

    await page.waitForFunction(
      (previous) =>
        document
          .querySelector("[data-region=events]")
          ?.getAttribute("data-total") !== previous,
      errorsBefore,
      { timeout: 30_000 },
    );
    const walMs = Math.max(1, Math.round(performance.now() - commitStart));
    await page.evaluate(
      ([count, ms]) => {
        window.__recording?.setFocus("both");
        window.__recording?.setStep(4, `4. Live psql · ${ms}ms`);
        window.__recording?.showSyncMetric(count, ms);
      },
      [added, walMs] as const,
    );
    await delay(2800);

    await shaping.send("Page.stopScreencast");
    assert.deepEqual(errors, [], "the page raised errors while recording");
    assert(painted.length > 0, "Chromium painted no frames");
    return [...painted, { file: "", seconds: Date.now() / 1000 }];
  } finally {
    await Promise.allSettled([pgClient.end(), browser.close()]);
  }
}

declare global {
  interface Window {
    __showcaseSetLiveSync?: (
      badge: { readonly added: number; readonly ms: number } | undefined,
    ) => void;
    __recording?: {
      setStep(step: 1 | 2 | 3 | 4, label?: string): void;
      setFocus(focus: "browser" | "terminal" | "both"): void;
      moveCursor(x: number, y: number): void;
      clickRipple(x: number, y: number): void;
      hideCursor(): void;
      typeTerminal(lines: readonly TerminalLine[]): Promise<void>;
      printTerminal(lines: readonly string[]): void;
      showSyncMetric(added: number, ms: number): void;
    };
  }
}

/**
 * Injects the animated pointer, click ripple, step transitions, and psql
 * terminal typer strictly for the recording session.
 */
function mountOverlay(): void {
  const css = `
#rec-cursor{position:fixed;top:0;left:0;width:22px;height:22px;z-index:99;pointer-events:none;opacity:0;transform:translate3d(480px,270px,0);transition:transform 400ms cubic-bezier(0.22,1,0.36,1),opacity 180ms ease;filter:drop-shadow(0 2px 4px rgba(0,0,0,0.55))}
#rec-ring{position:fixed;top:0;left:0;width:28px;height:28px;margin:-14px 0 0 -14px;border-radius:50%;border:2px solid #ffd24a;background:rgba(255,210,74,0.18);z-index:98;pointer-events:none;opacity:0;transform:scale(0.35)}
#rec-ring.pop{animation:rec-pop 340ms cubic-bezier(0.16,1,0.3,1) forwards}
@keyframes rec-pop{0%{opacity:0.95;transform:scale(0.35)}100%{opacity:0;transform:scale(1.65)}}
#rec-tick{position:fixed;top:0;left:0;width:1px;height:1px;background:#0b0c10;animation:rec-tick 0.06s steps(2) infinite alternate}
@keyframes rec-tick{to{opacity:0.99}}`;

  const cursorSvg =
    '<svg viewBox="0 0 24 24" width="22" height="22" fill="none" xmlns="http://www.w3.org/2000/svg">' +
    '<path d="M4.5 3.2L19.4 13.1L12.1 14.3L9.3 20.8L4.5 3.2Z" fill="#0b0c10" stroke="#f8fafc" stroke-width="1.8" stroke-linejoin="round"/>' +
    "</svg>";

  let cursorEl: HTMLDivElement | null = null;
  let ringEl: HTMLDivElement | null = null;

  const ensureElements = () => {
    if (!document.body) return;
    if (!cursorEl) {
      cursorEl = document.createElement("div");
      cursorEl.id = "rec-cursor";
      cursorEl.innerHTML = cursorSvg;
      document.body.append(cursorEl);
    }
    if (!ringEl) {
      ringEl = document.createElement("div");
      ringEl.id = "rec-ring";
      document.body.append(ringEl);
    }
  };

  const applyStepClasses = (active: number) => {
    for (const pill of document.querySelectorAll<HTMLElement>(
      ".step[data-step]",
    )) {
      const value = Number(pill.dataset.step);
      pill.classList.toggle("active", value === active);
      pill.classList.toggle("done", value < active);
    }
  };

  const recording: NonNullable<Window["__recording"]> = {
    setStep(step, label) {
      document.documentElement.dataset.step = String(step);
      applyStepClasses(step);
      if (label !== undefined) {
        const el = document.getElementById(`step-${step}`);
        if (el) el.textContent = label;
      }
    },
    setFocus(focus) {
      document.documentElement.dataset.focus = focus;
    },
    moveCursor(x, y) {
      ensureElements();
      if (!cursorEl) return;
      cursorEl.style.opacity = "1";
      // Offset so the SVG arrow tip (4.5, 3.2) lands directly on (x, y).
      cursorEl.style.transform = `translate3d(${x - 4}px, ${y - 3}px, 0)`;
    },
    clickRipple(x, y) {
      ensureElements();
      if (!ringEl) return;
      ringEl.style.left = `${x}px`;
      ringEl.style.top = `${y}px`;
      ringEl.classList.remove("pop");
      void ringEl.offsetWidth;
      ringEl.classList.add("pop");
    },
    hideCursor() {
      if (cursorEl) cursorEl.style.opacity = "0";
    },
    async typeTerminal(lines) {
      const idle = document.getElementById("term-idle");
      const out = document.getElementById("term-lines");
      if (idle) idle.style.display = "none";
      if (!out) return;
      out.textContent = "";
      for (const line of lines) {
        const row = document.createElement("div");
        out.append(row);
        if (line.comment !== undefined) {
          const span = document.createElement("span");
          span.className = "cmt";
          row.append(span);
          for (let end = 0; end <= line.comment.length; end += 4) {
            span.textContent = line.comment.slice(0, end);
            await new Promise((done) => setTimeout(done, 18));
          }
          span.textContent = line.comment;
        } else {
          if (line.prompt) {
            const p = document.createElement("span");
            p.className = "prompt";
            p.textContent = line.prompt;
            row.append(p);
          }
          const kw = line.kw ?? "";
          const rest = line.rest ?? "";
          const kwSpan = document.createElement("span");
          kwSpan.className = "kw";
          const restSpan = document.createElement("span");
          row.append(kwSpan, restSpan);
          const full = kw + rest;
          for (let end = 0; end <= full.length; end += 3) {
            kwSpan.textContent = full.slice(0, Math.min(end, kw.length));
            restSpan.textContent =
              end > kw.length ? full.slice(kw.length, end) : "";
            await new Promise((done) => setTimeout(done, 18));
          }
          kwSpan.textContent = kw;
          restSpan.textContent = rest;
        }
        await new Promise((done) => setTimeout(done, 70));
      }
    },
    printTerminal(lines) {
      const out = document.getElementById("term-lines");
      if (!out) return;
      const spacer = document.createElement("div");
      spacer.style.height = "6px";
      out.append(spacer);
      for (const line of lines) {
        const row = document.createElement("div");
        row.className = "out";
        row.textContent = line;
        out.append(row);
      }
    },
    showSyncMetric(added, ms) {
      const box = document.getElementById("term-metric");
      if (box) {
        box.hidden = false;
        box.innerHTML =
          `PostgreSQL WAL &rarr; browser` +
          `<b>${added} rows + counts in ${ms} ms</b>` +
          `<span>No polling &middot; no page reload</span>`;
      }
      window.__showcaseSetLiveSync?.({ added, ms });
    },
  };

  window.__recording = recording;

  const watch = new MutationObserver(() => {
    if (!document.head || !document.body) return;
    if (!document.getElementById("step-1")) return;
    watch.disconnect();
    const style = document.createElement("style");
    style.textContent = css;
    document.head.append(style);
    const tick = document.createElement("i");
    tick.id = "rec-tick";
    document.body.append(tick);
    applyStepClasses(1);
    ensureElements();
  });
  watch.observe(document, { childList: true, subtree: true });
}

async function eventTotal(page: Page): Promise<string> {
  return await page.evaluate(
    () =>
      document
        .querySelector("[data-region=events]")
        ?.getAttribute("data-total") ?? "",
  );
}

function writeConcatManifest(painted: readonly Frame[]): string {
  const list = ["ffconcat version 1.0"];
  for (const [index, frame] of painted.slice(0, -1).entries()) {
    const next = painted[index + 1];
    assert(next);
    list.push(
      `file ${frame.file}`,
      `duration ${Math.max(0.01, next.seconds - frame.seconds).toFixed(4)}`,
    );
  }
  list.push(`file ${painted.at(-2)?.file}`);
  const manifest = join(frames, "frames.ffconcat");
  writeFileSync(manifest, `${list.join("\n")}\n`);
  return manifest;
}

/** Two-pass flat-palette GIF: razor-sharp dark UI text, zero dithering noise. */
function encodeGif(painted: readonly Frame[]): void {
  const manifest = writeConcatManifest(painted);
  mkdirSync(dirname(OUTPUT), { recursive: true });
  const temporary = `${OUTPUT}.tmp`;
  const result = spawnSync(
    "ffmpeg",
    [
      "-v",
      "error",
      "-y",
      "-f",
      "concat",
      "-i",
      manifest,
      "-vf",
      `fps=${GIF_FPS},split[a][b];[a]palettegen=max_colors=128:stats_mode=diff[p];[b][p]paletteuse=dither=none:diff_mode=rectangle`,
      "-loop",
      "0",
      "-f",
      "gif",
      temporary,
    ],
    { encoding: "utf8" },
  );
  if (result.error || result.status !== 0)
    throw new Error(
      `ffmpeg gif failed: ${result.error?.message ?? result.stderr}`,
    );
  renameSync(temporary, OUTPUT);
}

/** Crisp 30 fps H.264 MP4 for social / Show HN / release notes. */
function encodeMp4(painted: readonly Frame[], mp4Path: string): void {
  const manifest = writeConcatManifest(painted);
  mkdirSync(dirname(mp4Path), { recursive: true });
  const temporary = `${mp4Path}.tmp.mp4`;
  const result = spawnSync(
    "ffmpeg",
    [
      "-v",
      "error",
      "-y",
      "-f",
      "concat",
      "-i",
      manifest,
      "-vf",
      `fps=${MP4_FPS},scale=trunc(iw/2)*2:trunc(ih/2)*2`,
      "-c:v",
      "libx264",
      "-pix_fmt",
      "yuv420p",
      "-crf",
      "19",
      "-preset",
      "slow",
      "-movflags",
      "+faststart",
      "-an",
      temporary,
    ],
    { encoding: "utf8" },
  );
  if (result.error || result.status !== 0)
    throw new Error(
      `ffmpeg mp4 failed: ${result.error?.message ?? result.stderr}`,
    );
  renameSync(temporary, mp4Path);
}

function report(): void {
  const probe = spawnSync(
    "ffprobe",
    [
      "-v",
      "error",
      "-show_entries",
      "format=duration",
      "-of",
      "csv=p=0",
      OUTPUT,
    ],
    { encoding: "utf8" },
  );
  const bytes = statSync(OUTPUT).size;
  process.stdout.write(
    `${JSON.stringify({
      outcome: "recorded",
      path: "docs/assets/calque-incidents-100k.gif",
      bytes,
      seconds: Number.parseFloat(probe.stdout),
      rows: CUT_ROWS,
      ...(MP4_OUTPUT
        ? { mp4Path: MP4_OUTPUT, mp4Bytes: statSync(MP4_OUTPUT).size }
        : {}),
    })}\n`,
  );
}
