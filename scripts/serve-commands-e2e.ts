#!/usr/bin/env node
/// <reference lib="dom" />
/**
 * Drives backend commands end to end from headless Chromium: the packaged
 * client's `execute`, an application backend in this script that runs each
 * command through `@calque/grant/commands` in a node-postgres transaction as a
 * database role of its own, and `calque serve --command-role` on that role.
 *
 * Two pages hold read-only grants. The writer executes the commands; the
 * reader applies no optimistic row, so what it shows came through the change
 * stream. The cases: rows of two collections shown before the backend
 * answers, then both replaced by one committed transaction; a rejection that
 * takes its rows back and leaves no receipt; an answer lost after the commit,
 * resent under the same id and run once; a serialization failure the client
 * resends; a server-computed value that replaces the optimistic one; and a
 * command that changes no served row.
 *
 * Usage: `pnpm serve:e2e:commands`. Requires Docker and a Rust toolchain.
 * `CALQUE_SERVE_E2E_POSTGRES_PORT` selects the container's host port
 * (default 55491) and `CALQUE_SERVE_E2E_KEEP_CONTAINER=1` leaves the container
 * running for a follow-up run.
 */
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer, type IncomingMessage } from "node:http";
import { createRequire } from "node:module";
import { join } from "node:path";
import process from "node:process";
import {
  CommandRejected,
  executeCommand,
  type CommandAnswer,
  type ExecuteCommandOptions,
} from "@calque/grant/commands";
import { Pool, type PoolClient } from "pg";
import type { Browser, Page } from "playwright";
import { reservedPort } from "./lib/ports.ts";
import {
  buildServeBinaries,
  ensurePostgresContainer,
  psqlIn,
  removePostgresContainer,
  repositoryRoot as root,
  run,
  servePage,
  startServe,
  stopServe,
  waitFor,
} from "./lib/serve-e2e.ts";

/** One rendered state of both collections, as the page records it. */
interface Frame {
  readonly projects: readonly (readonly [number, string])[];
  readonly tasks: readonly (readonly [number, string, boolean])[];
}

interface CommandAttempt {
  readonly state: string | null;
  readonly mutationId: string | null;
  readonly errorCode: string | null;
  readonly rejectionCode: string | null;
  readonly message: string;
}

/** What the page under test exposes; see the page's own `main.ts`. */
interface CommandsPageState {
  readonly state: string;
  readonly failure: string | null;
  readonly frames: readonly Frame[];
  readonly statuses: readonly {
    readonly mutationId: string;
    readonly command: string | null;
    readonly rows: readonly string[];
    readonly state: string;
  }[];
  readonly answers: readonly CommandAnswer[];
}

declare global {
  // `var` is required: TypeScript only attaches ambient global `var`
  // declarations to `typeof globalThis`.
  var __calqueCommandsState: () => CommandsPageState;
  var __calqueCommandsExecute: (
    name: string,
    input: unknown,
  ) => Promise<CommandAttempt>;
}

const runId = randomUUID().replaceAll("-", "").slice(0, 12);
const workDirectory = join(root, "target/serve-commands-e2e", runId);
const pageRoot = join(root, "target/client-serve-commands");
const calqueGrantBin = join(root, "client/packages/grant/bin/calque-grant.js");
const postgresPort = process.env.CALQUE_SERVE_E2E_POSTGRES_PORT ?? "55491";
const container = "calque-servee2e-pg18";
const keepContainer = process.env.CALQUE_SERVE_E2E_KEEP_CONTAINER === "1";
/** This run's own database, slot and application role. */
const runDatabase = `calque_commands_e2e_${runId}`;
const runSlot = `${runDatabase}_slot`;
const runPublication = `${runDatabase}_pub`;
const appRole = `${runDatabase}_app`;
const DATABASE_ENV = "CALQUE_SERVE_E2E_DATABASE_URL";
const GRANT_KEY_ENV = "CALQUE_SERVE_E2E_GRANT_KEY";
const GRANT_AUDIENCE = "serve-commands.e2e";
const READY_TIMEOUT_MS = 300_000;
const MOUNT_TIMEOUT_MS = 180_000;
const ECHO_TIMEOUT_MS = 60_000;
/** What the backend's session token stands for. */
const SESSION = "session-writer";
const USER = "user-writer";

const SEED_SQL = `
CREATE TABLE projects (
  id bigint PRIMARY KEY,
  name text NOT NULL,
  status text NOT NULL
);
CREATE TABLE tasks (
  id bigint PRIMARY KEY,
  project_id bigint NOT NULL REFERENCES projects(id),
  title text NOT NULL,
  done boolean NOT NULL DEFAULT false
);
CREATE TABLE audit (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  principal text NOT NULL,
  note text NOT NULL
);
INSERT INTO projects (id, name, status) VALUES
  (101, 'Atlas launch', 'at_risk'),
  (102, 'Billing reliability', 'completed');
INSERT INTO tasks (id, project_id, title, done) VALUES
  (1001, 101, 'Freeze the release candidate', false),
  (1002, 101, 'Review launch telemetry', false),
  (1003, 102, 'Rehearse regional failover', false);
CREATE PUBLICATION ${runPublication} FOR TABLE projects, tasks;
GRANT SELECT, UPDATE ON projects, tasks TO ${appRole};
GRANT SELECT, INSERT ON audit TO ${appRole};
`;

const INITIAL: Frame = {
  projects: [
    [101, "at_risk"],
    [102, "completed"],
  ],
  tasks: [
    [1001, "Freeze the release candidate", false],
    [1002, "Review launch telemetry", false],
    [1003, "Rehearse regional failover", false],
  ],
};
/** `INITIAL` once project 101 is completed. */
const COMPLETED: Frame = {
  projects: [
    [101, "completed"],
    [102, "completed"],
  ],
  tasks: [
    [1001, "Freeze the release candidate", true],
    [1002, "Review launch telemetry", true],
    [1003, "Rehearse regional failover", false],
  ],
};

function withTitle(frame: Frame, id: number, title: string): Frame {
  return {
    ...frame,
    tasks: frame.tasks.map((task) =>
      task[0] === id ? [id, title, task[2]] : task,
    ),
  };
}

const DROP_RUN_DATABASE_SQL = `
SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
  WHERE slot_name = '${runSlot}';
SELECT pg_terminate_backend(pid) FROM pg_stat_activity
  WHERE datname = '${runDatabase}' AND pid <> pg_backend_pid();
DROP DATABASE IF EXISTS ${runDatabase};
DROP ROLE IF EXISTS ${appRole};
`;

/** This run's own database, as the role that owns its tables. */
function psql(sql: string): string {
  return psqlIn(container, runDatabase, sql).trim();
}

/** A statement as the image's superuser, which may create a login role. */
function adminPsql(sql: string, stopOnError = true): void {
  run("docker", [
    "exec",
    container,
    "psql",
    "-U",
    "postgres",
    "-X",
    "-q",
    ...(stopOnError ? ["-v", "ON_ERROR_STOP=1"] : []),
    ...sql
      .split(";")
      .map((statement) => statement.trim())
      .filter((statement) => statement !== "")
      .flatMap((statement) => ["-c", statement]),
  ]);
}

/** What a case makes the backend do to the next request. */
interface Disturbance {
  /** Awaited before the command executes. */
  readonly hold?: Promise<void>;
  /** Closes the connection instead of answering. */
  readonly dropAnswer?: boolean;
  /** Raises a serialization failure in the command. */
  readonly serializationFailure?: boolean;
}

interface Backend {
  readonly url: string;
  /** Every request, with its answer or null where none was sent. */
  readonly requests: {
    readonly mutationId: string;
    readonly body: string;
    answer: CommandAnswer | null;
  }[];
  /** How often each command's own code ran. */
  readonly runs: Map<string, number>;
  readonly disturbances: Disturbance[];
  readonly close: () => Promise<void>;
}

/** The application's backend: one authenticated route and its commands. */
async function startBackend(
  pageOrigin: string,
  databaseUrl: string,
): Promise<Backend> {
  const pool = new Pool({ connectionString: databaseUrl, max: 4 });
  const requests: Backend["requests"] = [];
  const runs: Backend["runs"] = new Map();
  const disturbances: Disturbance[] = [];

  const transaction = async (
    work: (client: PoolClient) => Promise<void>,
  ): Promise<void> => {
    const client = await pool.connect();
    try {
      await client.query("BEGIN");
      await work(client);
      await client.query("COMMIT");
    } catch (error) {
      await client.query("ROLLBACK");
      throw error;
    } finally {
      client.release();
    }
  };

  const commandsOf = (
    user: string,
    disturbance: Disturbance | undefined,
  ): ExecuteCommandOptions<PoolClient>["commands"] => {
    const audit = (client: PoolClient, note: string) =>
      client.query("INSERT INTO audit (principal, note) VALUES ($1, $2)", [
        user,
        note,
      ]);
    const counted = (
      name: string,
      command: (client: PoolClient, input: never) => Promise<unknown>,
    ) => ({
      [name]: async (client: PoolClient, input: unknown) => {
        runs.set(name, (runs.get(name) ?? 0) + 1);
        if (disturbance?.serializationFailure)
          await client.query(
            "DO $$ BEGIN RAISE EXCEPTION 'conflict' USING ERRCODE = '40001'; END $$",
          );
        await command(client, input as never);
      },
    });
    return {
      ...counted(
        "project.complete",
        async (client, { projectId }: { projectId: number }) => {
          const updated = await client.query(
            "UPDATE projects SET status = 'completed' WHERE id = $1 AND status <> 'completed'",
            [projectId],
          );
          await client.query(
            "UPDATE tasks SET done = true WHERE project_id = $1",
            [projectId],
          );
          await audit(client, `completed ${String(projectId)}`);
          if (updated.rowCount === 0)
            throw new CommandRejected(
              "already_completed",
              `project ${String(projectId)} is completed`,
            );
        },
      ),
      ...counted("project.note", (client, { note }: { note: string }) =>
        audit(client, note),
      ),
      ...counted(
        "task.retitle",
        (client, { taskId, title }: { taskId: number; title: string }) =>
          client.query("UPDATE tasks SET title = upper($2) WHERE id = $1", [
            taskId,
            title,
          ]),
      ),
    };
  };

  const server = createServer((request, response) => {
    response.setHeader("access-control-allow-origin", pageOrigin);
    response.setHeader(
      "access-control-allow-headers",
      "authorization, content-type",
    );
    if (request.method === "OPTIONS") {
      response.writeHead(204).end();
      return;
    }
    if (request.headers.authorization !== `Bearer ${SESSION}`) {
      response.writeHead(401).end();
      return;
    }
    const handle = async (): Promise<void> => {
      const body = await text(request);
      const command = JSON.parse(body) as { readonly mutationId: string };
      const record: Backend["requests"][number] = {
        mutationId: command.mutationId,
        body,
        answer: null,
      };
      requests.push(record);
      const disturbance = disturbances.shift();
      await disturbance?.hold;
      const answer = await executeCommand(command, {
        principal: USER,
        transaction,
        accept: async (client, requestJson, principal) => {
          const { rows } = await client.query<{ accepted: boolean }>(
            "SELECT calque_commands.accept($1::text::jsonb, $2::text) AS accepted",
            [requestJson, principal],
          );
          return rows[0]?.accepted === true;
        },
        commands: commandsOf(USER, disturbance),
      });
      if (disturbance?.dropAnswer) {
        response.destroy();
        return;
      }
      record.answer = answer;
      response
        .writeHead(200, { "content-type": "application/json" })
        .end(JSON.stringify(answer));
    };
    handle().catch((error: unknown) => {
      process.stderr.write(`backend: ${String(error)}\n`);
      response.writeHead(500).end();
    });
  });
  const port = await reservedPort();
  server.listen(port, "127.0.0.1");
  return {
    url: `http://127.0.0.1:${String(port)}/commands`,
    requests,
    runs,
    disturbances,
    close: async () => {
      server.closeAllConnections();
      await new Promise<void>((done) => {
        server.close(() => done());
      });
      await pool.end();
    },
  };
}

async function text(request: IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of request) chunks.push(chunk as Buffer);
  return Buffer.concat(chunks).toString("utf8");
}

const stateOf = (page: Page): Promise<CommandsPageState> =>
  page.evaluate(() => globalThis.__calqueCommandsState());

const execute = (
  page: Page,
  name: string,
  input: unknown,
): Promise<CommandAttempt> =>
  page.evaluate(
    ([command, value]) => globalThis.__calqueCommandsExecute(command, value),
    [name, input] as const,
  );

/** Waits until the last state the page showed is `frame`. */
async function shows(page: Page, what: string, frame: Frame): Promise<void> {
  let last: unknown;
  await waitFor(what, ECHO_TIMEOUT_MS, async () => {
    const state = await stateOf(page);
    assert.equal(state.failure, null);
    last = state.frames.at(-1);
    return JSON.stringify(last) === JSON.stringify(frame);
  }).catch((error: unknown) => {
    throw new Error(`${String(error)}\nthe page shows ${JSON.stringify(last)}`);
  });
}

/** Waits until a mutation is canonical, and returns its statuses in order. */
async function canonical(page: Page, mutationId: string): Promise<string[]> {
  let states: string[] = [];
  await waitFor(`${mutationId} to be canonical`, ECHO_TIMEOUT_MS, async () => {
    const { statuses, failure } = await stateOf(page);
    assert.equal(failure, null);
    states = statuses
      .filter((status) => status.mutationId === mutationId)
      .map(({ state }) => state);
    return states.at(-1) === "canonical";
  });
  return states;
}

async function openPage(
  browser: Browser,
  pageOrigin: string,
  config: Readonly<Record<string, string>>,
  pageErrors: string[],
): Promise<Page> {
  const page = await browser.newPage();
  page.on("pageerror", (error) => pageErrors.push(String(error)));
  await page.addInitScript((value) => {
    Object.defineProperty(globalThis, "__calqueCommandsConfig", { value });
  }, config);
  await page.goto(pageOrigin, { waitUntil: "load", timeout: 60_000 });
  await waitFor("the page to mount", MOUNT_TIMEOUT_MS, async () => {
    const { state, failure, frames } = await stateOf(page);
    assert.equal(failure, null);
    return state === "ready" && frames.length > 0;
  });
  return page;
}

function accepted(attempt: CommandAttempt): string {
  assert.equal(attempt.state, "awaiting_canonical_echo", attempt.message);
  assert.ok(attempt.mutationId);
  return attempt.mutationId;
}

function receipts(mutationId: string): string {
  return psql(
    `SELECT count(*) FROM calque_internal.mutation_receipts WHERE mutation_id = '${mutationId}';`,
  );
}

async function main(): Promise<unknown> {
  mkdirSync(workDirectory, { recursive: true });
  const binaries = buildServeBinaries();
  run("pnpm", ["--filter", "@calque/client...", "build"]);
  run("pnpm", ["--filter", "@calque/grant", "build"]);
  run("pnpm", ["--filter", "@calque/client", "serve-commands:build"]);
  ensurePostgresContainer(container, postgresPort);
  const servePort = await reservedPort();
  const pagePort = await reservedPort();
  const pageOrigin = `http://127.0.0.1:${String(pagePort)}`;
  const databaseUrl = (role: string) =>
    `postgresql://${role}:${role === appRole ? "app" : "calque_test"}@127.0.0.1:${postgresPort}/${runDatabase}`;

  const manifest = JSON.parse(
    readFileSync(
      join(root, "tests/fixtures/config/serve-commands.config.json"),
      "utf8",
    ),
  ) as {
    sources: { databaseUrlEnv: string; slot: string; publication: string }[];
  };
  const [source] = manifest.sources;
  assert.ok(source);
  source.databaseUrlEnv = DATABASE_ENV;
  source.slot = runSlot;
  source.publication = runPublication;
  const configPath = join(workDirectory, "calque.config.json");
  writeFileSync(configPath, JSON.stringify(manifest));

  adminPsql(`
    CREATE ROLE ${appRole} LOGIN PASSWORD 'app';
    CREATE DATABASE ${runDatabase} OWNER calque_test`);
  psql(SEED_SQL);

  const keyFile = join(workDirectory, "grant-key.pem");
  const verificationKey = run(process.execPath, [
    calqueGrantBin,
    "keygen",
    "--key-file",
    keyFile,
    "--key-id",
    "serve-commands-e2e",
  ]).trim();
  // No `--command`: a command's authority is the backend's, not the grant's.
  const grant = (subject: string): string =>
    (
      JSON.parse(
        run(process.execPath, [
          calqueGrantBin,
          "mint",
          "--key-file",
          keyFile,
          "--key-id",
          "serve-commands-e2e",
          "--audience",
          GRANT_AUDIENCE,
          "--subject",
          subject,
          "--generation",
          "1",
          "--lifetime-seconds",
          "900",
        ]),
      ) as { readonly token: string }
    ).token;

  const serveLog: string[] = [];
  const serving = await startServe(
    join(binaries, "calque"),
    [
      "--config",
      configPath,
      "--state-dir",
      join(workDirectory, "state"),
      "--grant-audience",
      GRANT_AUDIENCE,
      "--grant-verification-key-env",
      GRANT_KEY_ENV,
      "--allow-origin",
      pageOrigin,
      "--command-role",
      appRole,
      "--port",
      String(servePort),
    ],
    {
      [DATABASE_ENV]: databaseUrl("calque_test"),
      [GRANT_KEY_ENV]: verificationKey,
    },
    serveLog,
    READY_TIMEOUT_MS,
  );
  const backend = await startBackend(pageOrigin, databaseUrl(appRole));
  const pageServer = servePage(pagePort, pageRoot);
  let browser: Browser | undefined;
  try {
    assert.equal(
      serving.contract.get("backend_commands"),
      "project.complete,project.note,task.retitle",
    );
    assert.equal(serving.contract.get("command_role"), appRole);

    const requireFromClient = createRequire(
      join(root, "client/packages/client/package.json"),
    );
    const { chromium } = requireFromClient(
      "playwright",
    ) as typeof import("playwright");
    const pageErrors: string[] = [];
    browser = await chromium.launch({ headless: true });
    const open = (role: string, session: string) =>
      openPage(
        browser as Browser,
        pageOrigin,
        {
          endpoint: `http://127.0.0.1:${String(servePort)}/`,
          grant: grant(`serve-commands-${role}`),
          deviceId: `serve-commands-${role}-${randomUUID()}`,
          commandsUrl: backend.url,
          session,
        },
        pageErrors,
      );
    const reader = await open("reader", "no session");
    const writer = await open("writer", SESSION);
    await shows(reader, "the reader's first rows", INITIAL);
    await shows(writer, "the writer's first rows", INITIAL);

    // ---- Rows of two collections, shown before the backend answers. ----
    const held = Promise.withResolvers<void>();
    backend.disturbances.push({ hold: held.promise });
    const completing = execute(writer, "project.complete", {
      projectId: 101,
      tasks: [1001, 1002],
    });
    await shows(writer, "the optimistic rows", COMPLETED);
    assert.equal(
      psql("SELECT status FROM projects WHERE id = 101;"),
      "at_risk",
      "the optimistic rows must precede the transaction",
    );
    await shows(reader, "the reader's rows before the commit", INITIAL);
    held.resolve();
    const completed = accepted(await completing);
    assert.deepEqual(await canonical(writer, completed), [
      "submitting",
      "awaiting_canonical_echo",
      "canonical",
    ]);
    await shows(reader, "the committed rows on the reader", COMPLETED);
    await shows(writer, "the committed rows on the writer", COMPLETED);
    assert.equal(
      psql(
        "SELECT status || ' ' || (SELECT bool_and(done) FROM tasks WHERE project_id = 101) FROM projects WHERE id = 101;",
      ),
      "completed true",
    );
    // One transaction over two collections reaches each page whole.
    for (const page of [reader, writer])
      for (const frame of (await stateOf(page)).frames)
        assert.ok(
          [INITIAL, COMPLETED].some(
            (whole) => JSON.stringify(whole) === JSON.stringify(frame),
          ),
          `a page showed part of a transaction: ${JSON.stringify(frame)}`,
        );
    const [submitting] = (await stateOf(writer)).statuses;
    assert.equal(submitting?.command, "project.complete");
    assert.deepEqual(submitting.rows, [
      "projects:101",
      "tasks:1001",
      "tasks:1002",
    ]);

    // ---- A rejection takes its rows back and leaves nothing behind. ----
    const auditBefore = psql("SELECT count(*) FROM audit;");
    const rejected = await execute(writer, "project.complete", {
      projectId: 102,
      tasks: [1003],
    });
    assert.equal(rejected.errorCode, "MUTATION_REJECTED", rejected.message);
    assert.equal(rejected.rejectionCode, "already_completed");
    assert.ok(rejected.mutationId);
    await shows(writer, "the rows before the rejected command", COMPLETED);
    const shown = (await stateOf(writer)).frames.some(
      ({ tasks }) => tasks.find(([id]) => id === 1003)?.[2] === true,
    );
    assert.ok(shown, "the rejected command's rows must have been shown");
    assert.equal(psql("SELECT done FROM tasks WHERE id = 1003;"), "f");
    assert.equal(psql("SELECT count(*) FROM audit;"), auditBefore);
    assert.equal(receipts(rejected.mutationId), "0");

    // ---- An answer lost after the commit: resent, and run once. ----
    const requestsBefore = backend.requests.length;
    const runsBefore = backend.runs.get("task.retitle") ?? 0;
    backend.disturbances.push({ dropAnswer: true });
    const lost = accepted(
      await execute(writer, "task.retitle", {
        taskId: 1001,
        title: "Freeze it twice",
      }),
    );
    const resent = backend.requests.slice(requestsBefore);
    assert.equal(resent.length, 2, "the lost answer must be asked for again");
    assert.deepEqual(
      resent.map(({ mutationId, answer }) => [mutationId, answer?.outcome]),
      [
        [lost, undefined],
        [lost, "accepted"],
      ],
    );
    assert.equal(resent[1]?.body, resent[0]?.body);
    assert.equal((backend.runs.get("task.retitle") ?? 0) - runsBefore, 1);
    assert.equal(receipts(lost), "1");
    await canonical(writer, lost);
    // The value PostgreSQL computed replaces the one the page showed.
    const retitled = withTitle(COMPLETED, 1001, "FREEZE IT TWICE");
    await shows(writer, "the committed title on the writer", retitled);
    await shows(reader, "the committed title on the reader", retitled);
    const optimisticTitle = JSON.stringify(
      withTitle(COMPLETED, 1001, "Freeze it twice"),
    );
    assert.ok(
      (await stateOf(writer)).frames.some(
        (frame) => JSON.stringify(frame) === optimisticTitle,
      ),
      "the writer must have shown its own title first",
    );
    assert.ok(
      !(await stateOf(reader)).frames.some(
        (frame) => JSON.stringify(frame) === optimisticTitle,
      ),
      "the reader must never show an optimistic title",
    );

    // ---- A serialization failure: rolled back, resent, and run again. ----
    backend.disturbances.push({ serializationFailure: true });
    const serialized = accepted(
      await execute(writer, "task.retitle", {
        taskId: 1002,
        title: "Review it",
      }),
    );
    assert.deepEqual(
      backend.requests
        .filter(({ mutationId }) => mutationId === serialized)
        .map(({ answer }) => answer?.outcome),
      ["retry", "accepted"],
    );
    await canonical(writer, serialized);
    const reviewed = withTitle(retitled, 1002, "REVIEW IT");
    await shows(reader, "the retried title on the reader", reviewed);
    await shows(writer, "the retried title on the writer", reviewed);

    // ---- A command that changes no served row is acknowledged too. ----
    const noted = accepted(
      await execute(writer, "project.note", { note: "seen" }),
    );
    await canonical(writer, noted);
    assert.equal(
      psql("SELECT principal FROM audit WHERE note = 'seen';"),
      USER,
    );
    await shows(writer, "the same rows after the note", reviewed);

    // ---- A page the backend does not know executes nothing. ----
    const stranger = await execute(reader, "project.note", { note: "no" });
    assert.equal(stranger.errorCode, "MUTATION_AMBIGUOUS", stranger.message);
    assert.equal(psql("SELECT count(*) FROM audit WHERE note = 'no';"), "0");

    assert.deepEqual(pageErrors, []);
    return {
      result: "PASS",
      runId,
      requests: backend.requests.length,
      runs: Object.fromEntries(backend.runs),
      writerFrames: (await stateOf(writer)).frames.length,
      readerFrames: (await stateOf(reader)).frames.length,
    };
  } catch (error) {
    process.stderr.write(
      `calque serve log:\n${serveLog.join("").slice(-8000)}\n`,
    );
    throw error;
  } finally {
    await browser?.close();
    await pageServer.close();
    await backend.close();
    await stopServe(serving);
  }
}

let status = 0;
try {
  process.stdout.write(`${JSON.stringify(await main(), null, 2)}\n`);
} catch (error) {
  status = 1;
  process.stderr.write(
    `serve-commands-e2e: ${error instanceof Error ? (error.stack ?? error.message) : String(error)}\n`,
  );
} finally {
  adminPsql(DROP_RUN_DATABASE_SQL, false);
  rmSync(workDirectory, { recursive: true, force: true });
  if (!keepContainer) removePostgresContainer(container);
}
process.exit(status);
