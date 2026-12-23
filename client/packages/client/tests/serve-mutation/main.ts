import { create } from "@bufbuild/protobuf";
import { change, changeFrameBodySha256, encodeFrame } from "@calque/protocol";
import {
  createSyncClient,
  MutationSubmissionError,
  type LiveQueryResource,
  type LiveQuerySnapshot,
  type SyncPublication,
} from "@calque/client";

import {
  schema,
  type ProjectsRow,
  type TasksRow,
} from "../demo/calque.generated.js";
import type {
  CanonicalEcho,
  MutationAttempt,
  MutationRequestRecord,
  RecoveryFrame,
  ServeMutationPageState,
  TaskRow,
  ProjectRow,
} from "./contract.js";

const configuration = globalThis.__calqueServeMutationConfig;
if (!configuration) {
  throw new Error(
    "__calqueServeMutationConfig must be injected before the page runs; this page has no defaults",
  );
}

const statusElement = requiredElement("status");
const summaryElement = requiredElement("summary");

function requiredElement(id: string): HTMLElement {
  const element = document.querySelector(`#${id}`);
  if (!(element instanceof HTMLElement))
    throw new Error(`the page is missing #${id}`);
  return element;
}

let pageState: ServeMutationPageState["state"] = "initializing";
let failure: string | null = null;
let publications = 0;
let taskPublications = 0;
let projectRows: readonly ProjectRow[] = [];
let taskRows: readonly TaskRow[] = [];
let projects: LiveQueryResource<readonly ProjectsRow[]> | undefined;
let tasks: LiveQueryResource<readonly TasksRow[]> | undefined;
let disposed = false;
const mutationRequests: MutationRequestRecord[] = [];
const attempts: MutationAttempt[] = [];
const canonicalEchoes: CanonicalEcho[] = [];
const watchedMutations = new Set<string>();
const recoveryFrames: RecoveryFrame[] = [];

let disconnect: (() => void) | undefined;
let refusal: Response | undefined;
let heldResponse: PromiseWithResolvers<void> | undefined;
let pausedBootstrap: PromiseWithResolvers<void> | undefined;
let readDuringRebuild: readonly TaskRow[] | null = null;
let snapshotRead: readonly TaskRow[] | null = null;
let onRebuild: (() => void) | undefined;

async function recordingFetch(
  input: RequestInfo | URL,
  init?: RequestInit,
): Promise<Response> {
  const url = input instanceof Request ? input.url : String(input);
  const path = new URL(url).pathname;
  if (path === "/v1/changes" && configuration?.role === "writer") {
    if (refusal) {
      const response = refusal;
      refusal = undefined;
      return response;
    }
    const response = await fetch(input, init);
    if (!response.ok || !response.body) return response;
    const stream = response.body.pipeThrough(
      new TransformStream({
        start(controller) {
          disconnect = () =>
            controller.error(new TypeError("change stream disconnected"));
        },
      }),
    );
    return new Response(stream, { headers: response.headers });
  }
  if (path === "/v1/bootstrap" && onRebuild) {
    onRebuild();
    onRebuild = undefined;
    pausedBootstrap = Promise.withResolvers();
    await pausedBootstrap.promise;
    pausedBootstrap = undefined;
  }
  if (path !== "/v1/mutations") return fetch(input, init);
  let response: Response;
  try {
    response = await fetch(input, init);
  } catch (error) {
    mutationRequests.push({ url, status: null, failure: String(error) });
    throw error;
  }
  mutationRequests.push({ url, status: response.status, failure: null });
  if (heldResponse) {
    await heldResponse.promise;
    throw new TypeError("mutation response lost after commit");
  }
  return response;
}

const client = createSyncClient({
  endpoint: configuration.endpoint,
  auth: () => ({
    bearerToken: configuration.grant,
  }),
  schema,
  deviceId: configuration.deviceId,
  fetch: recordingFetch,
  // The writer must fit both plans, including both query and heap reserves.
  memoryBudgetBytes: (configuration.role === "writer" ? 2 : 1) * 1024 ** 3,
});

/**
 * Whether the generated facade exposes each write method. The facade is built
 * from the generated schema, so both pages have `update` to call; only the
 * server knows the grant's command capability, so it refuses on the wire.
 */
function facadeWrites(): ServeMutationPageState["facadeWrites"] {
  const facade = client.db.tasks as unknown as Record<string, unknown>;
  return {
    insert: typeof facade.insert === "function",
    update: typeof facade.update === "function",
    delete: typeof facade.delete === "function",
  };
}

globalThis.__calqueServeMutationState = () => ({
  state: pageState,
  failure,
  publications,
  projects: projectRows,
  tasks: taskRows,
  facadeWrites: facadeWrites(),
  mutationRequests: [...mutationRequests],
  attempts: [...attempts],
  mutationStatuses: [...watchedMutations].map(
    (id) => [id, client.mutationStatus(id)?.state ?? "forgotten"] as const,
  ),
  canonicalEchoes: [...canonicalEchoes],
  taskPublications,
  recoveryFrames,
  bootstrapPaused: pausedBootstrap !== undefined,
  readDuringRebuild,
  snapshotRead,
});

// The echo may arrive before the POST settles. Start observing before any write.
client.subscribeMutations(({ mutationId, state, rows }) => {
  watchedMutations.add(mutationId);
  if (state !== "canonical") return;
  const observedAtEpochMs = Date.now();
  const key = Number(rows[0]?.key.id);
  void refresh()
    .then(() => {
      canonicalEchoes.push({
        mutationId,
        observedAtEpochMs,
        title: taskRows.find(([id]) => id === key)?.[1] ?? null,
      });
    })
    .catch(failClosed);
});

globalThis.__calqueServeMutationUpdateTask = async (id, title) => {
  let attempt: MutationAttempt;
  try {
    const result = await client.db.tasks.update({ id: BigInt(id) }, { title });
    attempt = {
      settled: "accepted",
      state: result.state,
      mutationId: result.mutationId,
      errorName: null,
      errorCode: null,
      errorMessage: null,
      statusAtSettle: client.mutationStatus(result.mutationId)?.state ?? null,
      settledAtEpochMs: Date.now(),
    };
  } catch (error) {
    const mutationId =
      error instanceof MutationSubmissionError ? error.mutationId : null;
    attempt = {
      settled: "refused",
      state: null,
      mutationId,
      errorName: error instanceof Error ? error.name : null,
      errorCode: error instanceof MutationSubmissionError ? error.code : null,
      errorMessage: error instanceof Error ? error.message : String(error),
      statusAtSettle:
        mutationId === null
          ? null
          : (client.mutationStatus(mutationId)?.state ?? null),
      settledAtEpochMs: Date.now(),
    };
  }
  await refresh();
  attempts.push(attempt);
  return attempt;
};

function cutStream(): void {
  if (!disconnect) throw new Error("no live change stream to disconnect");
  disconnect();
  disconnect = undefined;
}

globalThis.__calqueServeMutationRecover = {
  start(id, title) {
    heldResponse = Promise.withResolvers();
    cutStream();
    void globalThis
      .__calqueServeMutationUpdateTask(id, title)
      .catch(failClosed);
  },
  async resnapshot() {
    // Drop a populated view, then reattach it while the replacement plan is pending.
    const descending = client.db.tasks
      .query()
      .orderBy("id", "desc")
      .subscribe();
    const leave = descending.subscribe(() => undefined);
    await descending.promise;
    leave();
    const observe = (event: RecoveryFrame["event"]) => {
      try {
        recoveryFrames.push({
          event,
          ...visibleRows(),
          descending: readySnapshot(descending.getSnapshot()).map(taskRow),
        });
      } catch (error) {
        failClosed(error);
      }
    };
    onRebuild = () => {
      descending.subscribe(() => observe("descending"));
      projects?.subscribe(() => observe("projects"));
      tasks?.subscribe(() => observe("tasks"));
      observe("return");
      void client.db.tasks
        .query()
        .orderBy("id")
        .run()
        .then((rows) => {
          readDuringRebuild = rows.map(taskRow);
        })
        .catch(failClosed);
      client.subscribe(() => {
        const status = client.status;
        if (status.state === "initializing" && status.servingSnapshot)
          void client.db.tasks
            .query()
            .orderBy("id")
            .run()
            .then((rows) => {
              snapshotRead = rows.map(taskRow);
            })
            .catch(failClosed);
        if (client.status.state === "ready") {
          observe("ready");
          heldResponse?.resolve();
          heldResponse = undefined;
        }
      });
    };
    const frame = create(change.ChangeStreamFrameSchema, {
      protocolVersion: 1,
      body: {
        case: "error",
        value: {
          code: change.StreamErrorCode.CURSOR_BEFORE_RETENTION,
          message: "change cursor is before the retention floor",
          resnapshotRequired: true,
        },
      },
    });
    frame.bodySha256 = await changeFrameBodySha256(frame);
    refusal = new Response(
      encodeFrame(change.ChangeStreamFrameSchema, frame).slice(),
      {
        status: 410,
        headers: {
          "content-type": "application/vnd.calque.change.v1+protobuf",
        },
      },
    );
    cutStream();
  },
  resume() {
    pausedBootstrap?.resolve();
  },
};

function render(): void {
  statusElement.textContent = pageState;
  statusElement.dataset.state = pageState;
  summaryElement.textContent = `${configuration?.role ?? "page"}: ${projectRows.length} projects, ${taskRows.length} tasks, ${publications} publications`;
}

function readySnapshot<Rows>(snapshot: LiveQuerySnapshot<Rows>): Rows {
  if (snapshot.status === "error") throw snapshot.error;
  if (snapshot.status === "loading")
    throw new Error("a live query has no result after its read settled");
  return snapshot.result;
}

function taskRow(task: TasksRow): TaskRow {
  return [Number(task.id), task.title, task.done, Number(task.project_id)];
}

function visibleRows() {
  if (!projects || !tasks) throw new Error("the live queries are not open");
  return {
    projects: readySnapshot(projects.getSnapshot()).map(
      (project) => [Number(project.id), project.name, project.status] as const,
    ),
    tasks: readySnapshot(tasks.getSnapshot()).map(taskRow),
  };
}

async function refresh(): Promise<void> {
  if (!projects || !tasks) throw new Error("the live queries are not open");
  await Promise.all([projects.promise, tasks.promise]);
  const rows = visibleRows();
  projectRows = rows.projects;
  taskRows = rows.tasks;
  render();
}

function failClosed(error: unknown): void {
  if (disposed) return;
  pageState = "error";
  failure = error instanceof Error ? error.message : String(error);
  render();
}

function onStatus(): void {
  if (disposed) return;
  const status = client.status;
  if (status.state === "ready") {
    if (projects === undefined) {
      projects = client.db.projects.query().orderBy("id").subscribe();
      tasks = client.db.tasks.query().orderBy("id").subscribe();
      // The resources hold their listeners so the client keeps them live;
      // rendering follows publications so both tables show one cursor.
      projects.subscribe(() => undefined);
      tasks.subscribe(() => undefined);
    }
    void refresh()
      .then(() => {
        if (failure === null) pageState = "ready";
        render();
      })
      .catch(failClosed);
    return;
  }
  if (status.state === "error" || status.state === "locked") {
    failClosed(status.error);
    return;
  }
  if (status.state === "closed") {
    pageState = "closed";
    render();
  }
}

function onPublication(publication: SyncPublication): void {
  publications += 1;
  if (publication.changedCollections.includes("tasks")) taskPublications += 1;
  if (publication.changedCollections.length === 0) return;
  void refresh().catch(failClosed);
}

globalThis.addEventListener("pagehide", () => {
  disposed = true;
  void client.close();
});

render();
client.subscribe(onStatus);
client.subscribePublications(onPublication);
onStatus();
