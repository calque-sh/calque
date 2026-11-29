import {
  createSyncClient,
  MutationSubmissionError,
  type CommandAnswer,
  type ExecuteOptions,
  type LiveQueryResource,
  type LiveQuerySnapshot,
  type MutationStatus,
} from "@calque/client";

import {
  schema,
  type CalqueCollections,
  type ProjectsRow,
  type TasksRow,
} from "./calque.generated.js";

/**
 * The page `scripts/serve-commands-e2e.ts` drives: it executes backend
 * commands through the public client against the script's backend, and
 * records every state of the rows it showed.
 */

/** What the harness injects before any page script runs. */
interface CommandsPageConfig {
  readonly endpoint: string;
  readonly grant: string;
  readonly deviceId: string;
  /** Where the application's backend takes commands, and this page's session. */
  readonly commandsUrl: string;
  readonly session: string;
}

/** One rendered state of both collections, read at one cursor. */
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

interface CommandsPageState {
  readonly state: string;
  readonly failure: string | null;
  /** Every state this page showed, the latest last. */
  readonly frames: readonly Frame[];
  /** Every status of every mutation, in order. */
  readonly statuses: readonly {
    readonly mutationId: string;
    readonly command: string | null;
    readonly rows: readonly string[];
    readonly state: string;
  }[];
  readonly answers: readonly CommandAnswer[];
}

interface Commands {
  "project.complete": { readonly projectId: number; readonly tasks: number[] };
  "project.note": { readonly note: string };
  "task.retitle": { readonly taskId: number; readonly title: string };
}

declare global {
  // `var` is required: TypeScript only attaches ambient global `var`
  // declarations to `typeof globalThis`.
  var __calqueCommandsConfig: CommandsPageConfig | undefined;
  var __calqueCommandsState: () => CommandsPageState;
  var __calqueCommandsExecute: <Name extends keyof Commands>(
    name: Name,
    input: Commands[Name],
  ) => Promise<CommandAttempt>;
}

const configuration = globalThis.__calqueCommandsConfig;
if (!configuration) throw new Error("__calqueCommandsConfig is not injected");
const { endpoint, grant, deviceId, commandsUrl, session } = configuration;

const answers: CommandAnswer[] = [];
const client = createSyncClient({
  endpoint,
  auth: () => ({ bearerToken: grant }),
  schema,
  deviceId,
  commandExecutor: async (request, { signal }) => {
    const response = await fetch(commandsUrl, {
      method: "POST",
      headers: {
        authorization: `Bearer ${session}`,
        "content-type": "application/json",
      },
      body: JSON.stringify(request),
      signal,
    });
    if (!response.ok) throw new Error(`commands: ${response.status}`);
    const answer = (await response.json()) as CommandAnswer;
    answers.push(answer);
    return answer;
  },
});

let failure: string | null = null;
let projects: LiveQueryResource<readonly ProjectsRow[]> | undefined;
let tasks: LiveQueryResource<readonly TasksRow[]> | undefined;
let rendering = Promise.resolve();
const frames: Frame[] = [];
const statuses: MutationStatus[] = [];

const optimistic: {
  readonly [Name in keyof Commands]: (
    input: Commands[Name],
  ) => ExecuteOptions<CalqueCollections>["optimistic"];
} = {
  "project.complete":
    ({ projectId, tasks }) =>
    (db) => {
      db.projects.update({ id: BigInt(projectId) }, { status: "completed" });
      for (const id of tasks)
        db.tasks.update({ id: BigInt(id) }, { done: true });
    },
  "project.note": () => undefined,
  "task.retitle":
    ({ taskId, title }) =>
    (db) => {
      db.tasks.update({ id: BigInt(taskId) }, { title });
    },
};

globalThis.__calqueCommandsExecute = async (name, input) => {
  const write = optimistic[name](input);
  try {
    const accepted = await client.execute(
      name,
      input,
      write ? { optimistic: write } : {},
    );
    return {
      state: accepted.state,
      mutationId: accepted.mutationId,
      errorCode: null,
      rejectionCode: null,
      message: accepted.message,
    };
  } catch (error) {
    const refused =
      error instanceof MutationSubmissionError ? error : undefined;
    return {
      state: null,
      mutationId: refused?.mutationId ?? null,
      errorCode: refused?.code ?? null,
      rejectionCode: refused?.rejectionCode ?? null,
      message: String(error),
    };
  }
};

globalThis.__calqueCommandsState = () => ({
  state: failure === null ? client.status.state : "error",
  failure,
  frames: [...frames],
  statuses: statuses.map(({ mutationId, command, rows, state }) => ({
    mutationId,
    command: command ?? null,
    rows: rows.map(({ collection, key }) => `${collection}:${String(key.id)}`),
    state,
  })),
  answers: [...answers],
});

function result<Rows>(snapshot: LiveQuerySnapshot<Rows>): Rows {
  if (snapshot.status === "ready") return snapshot.result;
  throw snapshot.status === "error" ? snapshot.error : new Error("loading");
}

async function render(): Promise<void> {
  if (!projects || !tasks) return;
  await Promise.all([projects.promise, tasks.promise]);
  frames.push({
    projects: result(projects.getSnapshot()).map(
      ({ id, status }) => [Number(id), status] as const,
    ),
    tasks: result(tasks.getSnapshot()).map(
      ({ id, title, done }) => [Number(id), title, done] as const,
    ),
  });
}

function queueRender(): void {
  rendering = rendering.then(render).catch((error: unknown) => {
    failure = String(error);
  });
}

function onStatus(): void {
  if (client.status.state === "error") failure = String(client.status.error);
  if (client.status.state !== "ready" || projects) return;
  projects = client.db.projects.query().orderBy("id").subscribe();
  tasks = client.db.tasks.query().orderBy("id").subscribe();
  projects.subscribe(() => undefined);
  tasks.subscribe(() => undefined);
  queueRender();
}

client.subscribe(onStatus);
client.subscribePublications(queueRender);
client.subscribeMutations((status) => {
  statuses.push(status);
  queueRender();
});
onStatus();

/** What the generated command names refuse at compile time. */
export function refusedByTypes(): void {
  // @ts-expect-error the manifest declares no such command.
  void client.execute("project.delete", {});
  void client.execute(
    "project.note",
    {},
    {
      optimistic: (db) => {
        // @ts-expect-error a patch names no key column.
        db.tasks.update({ id: 1n }, { id: 2n });
        // @ts-expect-error a draft's row has its columns' types.
        db.tasks.update({ id: 1n }, { done: "yes" });
        // @ts-expect-error a draft of a collection the manifest does not serve.
        void db.audit;
      },
    },
  );
  // @ts-expect-error no crud command writes tasks, so a page writes them by command.
  void client.db.tasks.update;
}
