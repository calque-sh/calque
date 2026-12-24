import { create } from "@bufbuild/protobuf";
import {
  equalBytes,
  type QueryExecutionOptions,
  type QueryResult,
  type QuerySpecification,
  type QueryWindow,
  type QueryWindowResult,
  type TrustedArtifactChunks,
} from "@calque/core";
import { mutation } from "@calque/protocol";
import {
  ArtifactDecoder,
  ArtifactHashers,
  delay,
  EngineWorkerClient,
  hasherCount,
  StoredRowsError,
  type ColumnarMountState,
  type StoredArtifact,
  type StoredCopy,
} from "@calque/worker/columnar";
import {
  CatchUpLimitError,
  ColumnarLiveSession,
  sendCatchUp,
  type ColumnarLivePublication,
  type ColumnarLiveRequestOptions,
} from "@calque/worker/columnar-live";

import {
  isAbortSignalAborted,
  sealOptionalAbortSignal,
} from "../abort-signal.js";
import type { SealedSyncClientOptions } from "../client-options.js";
import type { SyncAuth, SyncPublication, SyncStatus } from "../client.js";
import { SyncError } from "../error.js";
import {
  commandInputJson,
  commandRequestJson,
  sealOptimistic,
  submitCommand,
} from "../command.js";
import { createCollectionFacades } from "../facade/collection.js";
import { recordDraft } from "../facade/draft.js";
import {
  type CellReaders,
  type FacadePort,
  type QueryRow,
  type QueryWindowRows,
  type SealedQueryRunOptions,
  type SealedQueryWindowOptions,
} from "../facade/port.js";
import type {
  GeneratedClientCollectionDescriptor,
  GeneratedClientColumnKind,
  GeneratedClientCrudOperation,
} from "../generated-schema.js";
import type {
  MutationAccepted,
  MutationResult,
  MutationRow,
} from "../mutation.js";
import {
  assertObserver,
  ObserverRegistry,
  once,
  reportObserverError,
} from "../observer.js";
import type { LiveQueryResource } from "../resource.js";
import {
  BOOTSTRAP_PROTOCOL_VERSION,
  bootstrapUrl,
  differingBootstrapParameter,
  discardStartedBootstrap,
  type StartedBootstrap,
  takeStartedBootstrap,
} from "../bootstrap-start.js";
import {
  ArtifactPreparingError,
  ArtifactCapabilityError,
  AuthUnavailableError,
  GrantRevokedError,
  MAX_PREPARING_WAIT_MS,
  PlanEndedError,
  artifactTransportProfile,
  DIRECT_COLUMNAR_ARTIFACT_MEDIA_TYPE,
  fetchArtifact,
  mutationOutcomeResult,
  readBootstrapPlan,
  requestBootstrapPlan,
  requestGrant,
  submitMutationBatch,
  type MutationPath,
} from "../transport.js";
import type { BootstrapPlan, PlanArtifact } from "../plan.js";
import {
  recordPublication,
  teardownActivation,
  type Activation,
  type MutationTable,
  type PublishedBatch,
} from "./activation.js";
import { afterNextPaint } from "./after-next-paint.js";
import {
  artifactBodyRefusal,
  sendArtifact,
  sendDecodedArtifact,
  sendStoredArtifact,
  type HandedChunks,
} from "./artifact-download.js";
import {
  laterMs,
  passes,
  Replan,
  retryDelayMs,
  transient,
} from "./bootstrap-retry.js";
import { encodeCrudOperation } from "./mutation-encoding.js";
import {
  MutationTracker,
  type ResubmittableMutation,
} from "./mutation-tracker.js";
import {
  CATCH_UP_COMMAND,
  CATCH_UP_COMMAND_VERSION,
  CRUD_COMMAND_PREFIX,
  CRUD_COMMAND_VERSION,
  rowKey,
} from "./mutation-tracking.js";
import {
  bindColumnarPlan,
  checkRenewal,
  collectionRelations,
  renewablePlan,
  sameSourceAndScope,
} from "./plan-binding.js";
import {
  nextRenewalAt,
  RENEWAL_CUTOFF_MS,
  renewalRetryable,
  waitUntil,
} from "./plan-renewal.js";
import { QueryFrames } from "./query-frames.js";
import {
  activationError,
  cancelled,
  optimismRefused,
  queryError,
  workerNotLoaded,
} from "./session-errors.js";
import {
  LOCKED_ABANDON_MESSAGE,
  MAX_EXPIRED_ASKS,
  MAX_RESNAPSHOT_REBUILDS,
  REBUILD_ABANDON_MESSAGE,
  RESET_ABANDON_MESSAGE,
  RESNAPSHOT_REBUILD_WINDOW_MS,
  REVOKED_ABANDON_MESSAGE,
  type AuthorizationRecovery,
} from "./session-recovery.js";
import type { RowStore, RowWriter } from "./stored-rows.js";
import { mark } from "./user-timing.js";
import type {
  ColumnarDecoderWorker,
  ColumnarEngineWorker,
  ColumnarHasherWorker,
} from "./worker.js";

const encoder = new TextEncoder();

type PublicationListener = (publication: SyncPublication) => void;

/**
 * Every public call reads the mount of the current epoch, so a `reset()` or
 * `close()` in flight drops an older result rather than delivering it late.
 */
export class ColumnarSession {
  readonly #options: SealedSyncClientOptions;
  readonly #workerFactory: () => ColumnarEngineWorker;
  readonly #hasherFactory: () => ColumnarHasherWorker;
  readonly #decoderFactory: () => ColumnarDecoderWorker;
  readonly #store: RowStore;
  /** The writers of loads that have not kept or dropped their copy yet. */
  readonly #storing = new Set<RowWriter>();
  /** Counts `clearStoredRows` calls, so a lookup one overlapped keeps nothing. */
  #clears = 0;
  readonly #collections: readonly GeneratedClientCollectionDescriptor[];
  readonly #columns = new Map<
    string,
    ReadonlyMap<string, GeneratedClientColumnKind>
  >();
  /** The session's own id, or the id of the started request it adopted. */
  #clientInstanceId: string = crypto.randomUUID();
  /** The configured device, or the device of the started request it adopted. */
  #deviceId: string;
  /**
   * The bootstrap request the page started, taken from the slot by the first
   * client constructed and considered only by its first activation.
   */
  #started: StartedBootstrap | undefined;
  readonly #listeners = new ObserverRegistry<true>();
  readonly #publicationListeners = new Set<PublicationListener>();
  readonly #queries = new QueryFrames({
    active: () => this.#readable(),
    ready: () => this.#ready(undefined, "read"),
    closed: () => this.#closed,
    onFrame: (changed) => {
      if (changed) this.#holdForPaint();
      this.#unshown.clear();
    },
  });
  /** Optimistic writes applied since the page last adopted a frame. */
  readonly #unshown = new Set<string>();
  /**
   * Writes a frame has put on the page that the browser has not painted yet,
   * and the publications held until it has, in order.
   */
  #painting:
    | { readonly mutationIds: Set<string>; readonly held: PublishedBatch[] }
    | undefined;
  readonly mutations: MutationTracker<Activation>;
  readonly db: Readonly<Record<string, object>>;
  /** What the facades of `db` ask this session for. */
  readonly port: FacadePort;
  /**
   * Aborted when the session moves to another epoch, which ends the load the
   * epoch has in flight and keeps it from ever activating.
   */
  #epoch = new AbortController();
  #status: SyncStatus = { state: "initializing" };
  #activation: Activation | undefined;
  /** Suspended until the replacement plan proves both workers can coexist. */
  #previous: Activation | undefined;
  /** Whether reads are served from `#previous` meanwhile. */
  #previousServes = false;
  #applying = 0;
  #pending: Promise<void> | undefined;
  #closed = false;
  /** Explicit snapshot rebuilds started inside the current window. */
  #rebuilds = 0;
  #runningCatchUp: Promise<void> | undefined;
  #nextCatchUp: Promise<void> | undefined;
  /** When the window those rebuilds are counted against closes. */
  #rebuildWindowEndsAt: number | undefined;
  /**
   * Set while the session rebuilds because its authorization was revoked or
   * expired. A rebuild that then fails for any reason locks the session
   * rather than reporting an error an application might retry.
   */
  #recovering: AuthorizationRecovery | undefined;
  /** Watches the grant of the rows on the page; unset while it shows none. */
  #shown: AbortController | undefined;
  /** Calls to `auth()` in a row that gave an expired session no new grant. */
  #unanswered = 0;
  /** The last bearer the server issued a plan for. */
  #accepted: string | undefined;

  constructor(
    options: SealedSyncClientOptions,
    workerFactory: () => ColumnarEngineWorker,
    hasherFactory: () => ColumnarHasherWorker,
    decoderFactory: () => ColumnarDecoderWorker,
    store: RowStore,
  ) {
    if (options.schema.collections.length === 0)
      throw new TypeError("the schema carries no generated collections");
    this.#options = options;
    this.mutations = new MutationTracker<Activation>({
      mutationResends: options.mutationResends,
      active: () => this.#activation,
      ready: () => this.#ready(undefined),
      signal: () => this.#epoch.signal,
      hasHeldEcho: (mutationId) =>
        this.#painting?.held.some(({ applied }) =>
          applied.acknowledgedMutationIds.includes(mutationId),
        ) ?? false,
      drop: (activation, mutationId) =>
        this.#dropMutation(activation, mutationId),
      fail: (error) => this.#fail(error),
      planEnded: (error) =>
        this.#streamFailed(
          new SyncError(
            "AUTHORIZATION_EXPIRED",
            "auth",
            "reset",
            error.message,
            { cause: error },
          ),
        ),
    });
    this.#deviceId = options.deviceId;
    this.#workerFactory = workerFactory;
    this.#hasherFactory = hasherFactory;
    this.#decoderFactory = decoderFactory;
    this.#store = store;
    this.#collections = options.schema.collections;
    for (const collection of this.#collections)
      this.#columns.set(
        collection.id,
        new Map(collection.columns.map(({ name, kind }) => [name, kind])),
      );
    this.port = {
      columnsOf: (collection) => this.columnsOf(collection),
      runQuery: (specification, options) =>
        this.runQuery(specification, options),
      runTogether: (specifications, options) =>
        this.runTogether(specifications, options),
      runWindow: (specification, window, options) =>
        this.runWindow(specification, window, options),
      subscribeQuery: (specification, dependencies, options, readers) =>
        this.subscribeQuery(specification, dependencies, options, readers),
      subscribeWindow: (
        specification,
        dependencies,
        window,
        options,
        readers,
      ) =>
        this.subscribeWindow(
          specification,
          dependencies,
          window,
          options,
          readers,
        ),
      slice: (collection, start, count, columns, signal) =>
        this.slice(collection, start, count, columns, signal),
      mutate: (collection, operation, key, values) =>
        this.mutateCollection(collection, operation, key, values),
    };
    this.db = createCollectionFacades(this.port, this.#collections);
    this.#started = takeStartedBootstrap();
    this.#pending = this.#load(this.#epoch.signal, false);
  }

  get status(): SyncStatus {
    return Object.freeze(this.#status);
  }

  subscribe(listener: () => void): () => void {
    assertObserver(listener);
    this.#listeners.set(listener, true);
    return once(() => {
      this.#listeners.delete(listener);
    });
  }

  /** Runs `listener` after each publication the session adopts. */
  subscribePublications(listener: PublicationListener): () => void {
    assertObserver(listener);
    this.#publicationListeners.add(listener);
    return once(() => {
      this.#publicationListeners.delete(listener);
    });
  }

  async refresh(signal?: AbortSignal): Promise<void> {
    this.#assertOpen();
    if (this.#status.state === "error") {
      await this.reset();
      return;
    }
    await this.#ready(signal);
  }

  async reset(): Promise<void> {
    this.#assertOpen();
    // The application asked for a fresh start; a lock, or a rebuild that
    // would end in one, is over.
    this.#recovering = undefined;
    await this.#restart("reset");
  }

  /** Park writes immediately. Only an ordinary resnapshot can keep a reader. */
  async #restart(
    reason: "reset" | "snapshot" | AuthorizationRecovery,
  ): Promise<void> {
    const epoch = this.#nextEpoch();
    const previous = this.#activation;
    this.#activation = undefined;
    if (
      previous &&
      reason === "snapshot" &&
      !this.#recovering &&
      this.#applying === 0 &&
      !this.mutations.hasPending &&
      previous.state.pendingMutationIds.length === 0 &&
      !this.#painting &&
      previous.grant.expiresAt > Date.now()
    ) {
      previous.renewal.abort();
      previous.live?.stop();
      this.#previous = previous;
    }
    // A settled #pending would starve teardown by polling on every microtask.
    const gate: PromiseWithResolvers<void> = Promise.withResolvers();
    this.#pending = gate.promise;
    this.#status = { state: "initializing" };
    // An explicit reset can switch principals, and a grant that ended shows
    // nothing more.
    if (reason !== "snapshot") this.#hideRows();
    if (!epoch.aborted) this.#listeners.notify();
    this.#abandonPendingMutations(
      reason === "reset"
        ? RESET_ABANDON_MESSAGE
        : reason === "revoked"
          ? REVOKED_ABANDON_MESSAGE
          : REBUILD_ABANDON_MESSAGE,
    );
    try {
      if (previous && previous !== this.#previous)
        await teardownActivation(previous);
      if (epoch.aborted) return;
      this.#pending = this.#load(epoch, true);
    } finally {
      gate.resolve();
    }
    await this.#pending;
  }

  #retirePrevious(): void {
    const previous = this.#previous;
    this.#previous = undefined;
    this.#previousServes = false;
    if (previous) void teardownActivation(previous);
  }

  /**
   * Takes the rows of `activation` off the page when their grant ends, whether
   * the session still serves them, rebuilds or stopped in an error. A server
   * the page cannot reach cannot say that the grant ended.
   */
  async #hideAtExpiry(activation: Activation): Promise<void> {
    this.#shown?.abort();
    const shown = new AbortController();
    this.#shown = shown;
    // Each renewal moves the end.
    while (!shown.signal.aborted && Date.now() < activation.grant.expiresAt)
      await waitUntil(activation.grant.expiresAt, shown.signal);
    if (shown.signal.aborted) return;
    if (this.#activation === activation) {
      this.#streamFailed(
        new SyncError(
          "AUTHORIZATION_EXPIRED",
          "auth",
          "reset",
          "this page's grant expired",
        ),
      );
      return;
    }
    this.#recovering ??= "expired";
    this.#retirePrevious();
    const epoch = this.#epoch.signal;
    const status = this.#status;
    if (status.state === "initializing")
      this.#status = { state: "initializing" };
    this.#hideRows(status.state === "error" ? status.error : undefined);
    if (!epoch.aborted && this.#status !== status) this.#listeners.notify();
  }

  #hideRows(error?: SyncError): void {
    this.#shown?.abort();
    this.#shown = undefined;
    this.#queries.discard(error);
  }

  #readable(): Activation | undefined {
    if (this.#activation) return this.#activation;
    const previous = this.#previous;
    if (
      previous &&
      this.#previousServes &&
      Date.now() < previous.grant.expiresAt
    )
      return previous;
    return undefined;
  }

  /** Ends the current epoch and returns the signal of the next one. */
  #nextEpoch(): AbortSignal {
    this.#epoch.abort(cancelled("sync"));
    this.#retirePrevious();
    this.#epoch = new AbortController();
    return this.#epoch.signal;
  }

  /**
   * Erases the working set this browser keeps, and keeps nothing of a load
   * in flight. The mount in memory stays.
   */
  async clearStoredRows(): Promise<void> {
    this.#clears += 1;
    for (const writer of this.#storing) writer.abandon();
    this.#storing.clear();
    await this.#store.erase();
  }

  /** `clearStoredRows`, for a session that lost its authorization. */
  #eraseStoredRows(): void {
    this.clearStoredRows().catch(() => undefined);
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    this.#nextEpoch();
    const previous = this.#activation;
    this.#activation = undefined;
    this.#shown?.abort();
    this.#painted();
    const closedError = new SyncError(
      "CLOSED",
      "client",
      "none",
      "the client is closed",
    );
    this.#queries.close(closedError);
    this.mutations.close(closedError);
    if (previous) await teardownActivation(previous);
    this.#setStatus({ state: "closed" });
  }

  columnsOf(
    collection: string,
  ): ReadonlyMap<string, GeneratedClientColumnKind> | undefined {
    return this.#columns.get(collection);
  }

  async runQuery(
    specification: QuerySpecification,
    options: SealedQueryRunOptions,
  ): Promise<QueryResult> {
    const activation = await this.#ready(options.signal, "read");
    return (
      await this.#execute(activation, (engine) =>
        engine.query(specification, executionBounds(options), options.signal),
      )
    ).result;
  }

  async runTogether(
    specifications: readonly QuerySpecification[],
    options: SealedQueryRunOptions,
  ): Promise<readonly QueryResult[]> {
    const activation = await this.#ready(options.signal, "read");
    const members = specifications.map((specification) => ({
      type: "query" as const,
      specification,
      options: executionBounds(options),
    }));
    return this.#execute(activation, async (engine) => {
      const { results } = await engine.frame(members, options.signal, true);
      return results.map((outcome) => {
        if (!outcome) throw new Error("a query of the frame has no result");
        if (!outcome.ok) throw outcome.error;
        return outcome.result;
      });
    });
  }

  async runWindow(
    specification: QuerySpecification,
    window: QueryWindow,
    options: SealedQueryWindowOptions,
  ): Promise<QueryWindowResult> {
    const activation = await this.#ready(options.signal, "read");
    return (
      await this.#execute(activation, (engine) =>
        engine.window(
          specification,
          window,
          options.maxBytes === undefined ? {} : { maxBytes: options.maxBytes },
          options.signal,
        ),
      )
    ).result;
  }

  subscribeQuery(
    specification: QuerySpecification,
    dependencies: readonly string[],
    options: QueryExecutionOptions,
    readers: CellReaders,
  ): LiveQueryResource<readonly QueryRow[]> {
    this.#assertOpen();
    return this.#queries.subscribe<readonly QueryRow[]>(
      specification,
      dependencies,
      options,
      undefined,
      readers,
    );
  }

  subscribeWindow(
    specification: QuerySpecification,
    dependencies: readonly string[],
    window: QueryWindow,
    options: QueryExecutionOptions,
    readers: CellReaders,
  ): LiveQueryResource<QueryWindowRows> {
    this.#assertOpen();
    return this.#queries.subscribe<QueryWindowRows>(
      specification,
      dependencies,
      options,
      window,
      readers,
    );
  }

  async slice(
    collection: string,
    start: number,
    count: number,
    columns: readonly string[],
    signal: AbortSignal | undefined,
  ): Promise<readonly (readonly unknown[])[]> {
    const activation = await this.#ready(signal, "read");
    const total = activation.state.collectionRows[collection] ?? 0;
    const available = Math.max(0, Math.min(count, total - start));
    if (available === 0) return Object.freeze([]);
    return (
      await this.#execute(activation, (engine) =>
        engine.rows(collection, start, available, columns, signal),
      )
    ).rows;
  }

  /** Writes one row through Calque. */
  async mutateCollection(
    collection: string,
    operation: GeneratedClientCrudOperation,
    key: Readonly<Record<string, unknown>>,
    values: Readonly<Record<string, unknown>> | undefined,
  ): Promise<MutationAccepted> {
    const activation = await this.#ready(undefined);
    const table = activation.tables.get(collection);
    if (!table)
      throw new SyncError(
        "MUTATION_REJECTED",
        "mutation",
        "none",
        `${operation} on ${collection}: the collection is not served by this session`,
      );
    const commandName = `${CRUD_COMMAND_PREFIX}${table.binding.tableId}`;
    const encoded = encodeCrudOperation({
      descriptor: table.descriptor,
      schema: table.schema,
      binding: table.binding,
      operation,
      key,
      values,
    });
    const baseCursor = activation.state.cursor;
    if (!baseCursor)
      throw new SyncError(
        "MUTATION_REJECTED",
        "mutation",
        "none",
        "the mount has no cursor to base a mutation on",
      );
    const mutationId = crypto.randomUUID();
    return this.#mutate(
      {
        activation,
        target: {
          mutationId,
          rows: [{ collection, key: rowKey(table.descriptor, key) }],
        },
        prepare: this.#submission(activation, "v1/mutations", {
          mutationId,
          commandName,
          commandVersion: CRUD_COMMAND_VERSION,
          canonicalInput: encoded.bytes,
          baseCursor,
          tableId: encoded.tableId,
          primaryKeys: [encoded.primaryKey],
        }),
      },
      [encoded.optimisticBytes],
    );
  }

  /**
   * One request for a command of Calque's own. Each attempt takes fresh
   * credentials, and the scope token of the plan in force, which a renewal may
   * have replaced since the attempt before.
   */
  #submission(
    activation: Activation,
    path: MutationPath,
    command: {
      readonly mutationId: string;
      readonly commandName: string;
      readonly commandVersion: number;
      readonly canonicalInput: Uint8Array;
      readonly baseCursor: Uint8Array;
      readonly tableId: string;
      readonly primaryKeys: readonly Uint8Array[];
    },
  ): ResubmittableMutation<Activation>["prepare"] {
    const { baseCursor, tableId, primaryKeys, ...envelope } = command;
    const request = create(mutation.MutationBatchRequestSchema, {
      protocolVersion: 1,
      clientInstanceId: this.#clientInstanceId,
      deviceId: this.#deviceId,
      mutations: [
        create(mutation.MutationEnvelopeSchema, {
          ...envelope,
          baseCursor: create(mutation.CursorSchema, { token: baseCursor }),
          createdAtUnixMicros: BigInt(Date.now()) * 1_000n,
          expectedVersions: [],
          declaredFootprint: create(mutation.MutationFootprintSchema, {
            rows: primaryKeys.map((primaryKey) =>
              create(mutation.AffectedRowSchema, { tableId, primaryKey }),
            ),
            tableIds: [tableId],
          }),
        }),
      ],
    });
    return async () => {
      const { bearerToken } = await requestGrant(this.#options.auth);
      return async () =>
        mutationOutcomeResult(
          await submitMutationBatch({
            fetch: this.#options.fetch,
            endpoint: this.#options.endpointUrl,
            path,
            bearerToken,
            request: {
              ...request,
              authorizationScopeToken: encoder.encode(
                activation.grant.scopeToken,
              ),
            },
          }),
        );
    };
  }

  /**
   * Resolves once the page holds every transaction committed before the call.
   * A call made while a mark is out waits for the next one, which it shares
   * with every other such call: the one out may have committed too early.
   */
  catchUp(options?: { readonly signal?: AbortSignal }): Promise<void> {
    const signal = sealOptionalAbortSignal(options?.signal);
    const caughtUp = this.#sharedCatchUp();
    return signal ? untilAborted(caughtUp, signal) : caughtUp;
  }

  #sharedCatchUp(): Promise<void> {
    if (this.#nextCatchUp) return this.#nextCatchUp;
    const start = (): Promise<void> => {
      this.#nextCatchUp = undefined;
      const running = this.#mark().finally(() => {
        if (this.#runningCatchUp === running) this.#runningCatchUp = undefined;
      });
      this.#runningCatchUp = running;
      return running;
    };
    if (!this.#runningCatchUp) return start();
    this.#nextCatchUp = this.#runningCatchUp.then(start, start);
    return this.#nextCatchUp;
  }

  /** Sends the catch-up command, again after a rebuild, until its echo. */
  async #mark(): Promise<void> {
    for (;;) {
      const activation = await this.#ready(undefined);
      const [table] = activation.tables.values();
      const baseCursor = activation.state.cursor;
      if (!table || !baseCursor)
        throw new SyncError(
          "INTERNAL_ERROR",
          "mutation",
          "none",
          "the mount has no table or no cursor to catch up from",
        );
      const { tableId } = table.binding;
      const mutationId = crypto.randomUUID();
      try {
        await this.#mutate(
          {
            activation,
            target: { mutationId, command: CATCH_UP_COMMAND, rows: [] },
            prepare: this.#submission(activation, "v1/catch-up", {
              mutationId,
              commandName: CATCH_UP_COMMAND,
              commandVersion: CATCH_UP_COMMAND_VERSION,
              canonicalInput: encoder.encode(tableId),
              baseCursor,
              tableId,
              primaryKeys: [],
            }),
          },
          [],
        );
        return await this.mutations.echoed(mutationId);
      } catch (error) {
        // A mark writes nothing, so one lost to a rebuild is sent again.
        if (this.#activation !== activation) continue;
        // Nothing waits for its echo any more. The engine refuses the drop when
        // a refusal or an echo dropped it already, which is as good.
        this.mutations.forget(mutationId);
        await activation.engine.drop(mutationId).catch(() => undefined);
        throw error;
      }
    }
  }

  /** Has the application's backend execute one command. */
  async execute(
    command: string,
    input: unknown,
    options: unknown,
  ): Promise<MutationAccepted> {
    if (!this.#options.schema.commands?.includes(command))
      throw new TypeError(
        `${command} is not a backend command the generated schema names`,
      );
    const executor = this.#options.commandExecutor;
    if (!executor)
      throw new TypeError(
        "execute needs the commandExecutor option of createSyncClient",
      );
    const optimistic = sealOptimistic(options);
    const draft = optimistic ? recordDraft(this.#collections, optimistic) : [];
    const inputJson = commandInputJson(input);
    const activation = await this.#ready(undefined);
    const rows: MutationRow[] = [];
    const operations = draft.map(({ collection, operation, key, values }) => {
      const table = activation.tables.get(collection);
      if (!table)
        throw new SyncError(
          "MUTATION_REJECTED",
          "mutation",
          "none",
          `${command} writes ${collection}, which is not served by this session`,
        );
      const { descriptor, schema, binding } = table;
      rows.push({ collection, key: rowKey(descriptor, key) });
      return encodeCrudOperation({
        descriptor,
        schema,
        binding,
        operation,
        key,
        values,
      }).optimisticBytes;
    });
    const mutationId = crypto.randomUUID();
    const { source, scopeHash } = activation.plan;
    const requestJson = commandRequestJson(inputJson, {
      protocol: 1,
      mutationId,
      command,
      sourceEpoch: source.sourceEpoch,
      authorizationGeneration: source.authorizationGeneration,
      policyHash: source.authorizationPolicyHash,
      scopeHash,
      deviceId: this.#deviceId,
      clientInstanceId: this.#clientInstanceId,
    });
    const send = (): Promise<MutationResult> =>
      submitCommand({
        executor,
        requestJson,
        mutationId,
        retryAfterMs: this.#options.mutationResends.delayMs,
      });
    return this.#mutate(
      {
        activation,
        target: { mutationId, command, rows },
        prepare: () => Promise.resolve(send),
      },
      operations,
    );
  }

  /**
   * Applies one mutation to the overlay, nudges the change stream so the poll
   * in flight restarts carrying the new pending id unless that stream
   * acknowledges the write unnamed, then takes a grant and submits it. Only
   * the canonical echo confirms it.
   */
  async #mutate(
    written: ResubmittableMutation<Activation>,
    operations: readonly Uint8Array[],
  ): Promise<MutationAccepted> {
    const { activation, target } = written;
    const { mutationId } = target;
    let applied: { readonly state: ColumnarMountState };
    this.#applying += 1;
    try {
      applied = await activation.engine.mutate(mutationId, operations);
    } catch (error) {
      if (this.#activation !== activation) throw cancelled("mutation");
      throw optimismRefused(error);
    } finally {
      this.#applying -= 1;
    }
    if (this.#activation !== activation) throw cancelled("mutation");
    activation.state = applied.state;
    if (operations.length > 0) this.#unshown.add(mutationId);
    this.mutations.submitting(target);
    this.#queries.rerun(activation);
    // The server tells the open stream of a write it took itself.
    if (target.command === undefined || target.command === CATCH_UP_COMMAND)
      activation.live?.nudgeForWrite();
    else activation.live?.nudge();
    return this.mutations.submit(written);
  }

  async #dropMutation(
    activation: Activation,
    mutationId: string,
  ): Promise<void> {
    this.#unshown.delete(mutationId);
    if (this.#activation !== activation) return;
    try {
      const dropped = await activation.engine.drop(mutationId);
      if (this.#activation !== activation) return;
      activation.state = dropped.state;
      this.#queries.rerun(activation);
    } catch (error) {
      if (this.#activation !== activation) return;
      const reported = this.#rebuildOrReport(activationError(error));
      if (reported) this.#fail(reported);
    }
  }

  #confirmMutation(mutationId: string): void {
    this.#unshown.delete(mutationId);
    this.mutations.confirm(mutationId);
  }

  /**
   * The mount that held these deltas is gone; whether the server committed
   * them is unknown until a fresh activation shows the rows.
   */
  #abandonPendingMutations(message: string): void {
    // A held echo has confirmed its mutations already.
    this.#painted();
    this.#unshown.clear();
    this.mutations.abandon(message);
  }

  /**
   * Holds the publications that confirm the writes this frame puts on the
   * page until the browser has painted it, so the page shows each write
   * before it shows the write confirmed.
   */
  #holdForPaint(): void {
    if (this.#unshown.size === 0) return;
    if (this.#painting) {
      for (const mutationId of this.#unshown)
        this.#painting.mutationIds.add(mutationId);
      return;
    }
    const painting = { mutationIds: new Set(this.#unshown), held: [] };
    if (
      afterNextPaint(() => {
        if (this.#painting === painting) this.#painted();
      })
    )
      this.#painting = painting;
  }

  /** Adopts the publications held for a paint, in order. */
  #painted(): void {
    const held = this.#painting?.held ?? [];
    this.#painting = undefined;
    for (const publication of held)
      if (this.#activation === publication.activation)
        this.#adoptPublication(publication);
      else
        for (const mutationId of publication.applied.acknowledgedMutationIds)
          this.#confirmMutation(mutationId);
  }

  async #execute<Answer>(
    activation: Activation,
    run: (engine: EngineWorkerClient) => Promise<Answer>,
  ): Promise<Answer> {
    let answer: Answer;
    try {
      answer = await run(activation.engine);
    } catch (error) {
      if (this.#readable() !== activation) throw cancelled("query");
      throw queryError(error);
    }
    if (this.#readable() !== activation) throw cancelled("query");
    return answer;
  }

  #assertOpen(): void {
    if (this.#closed)
      throw new SyncError("CLOSED", "client", "none", "the client is closed");
  }

  async #ready(
    signal: AbortSignal | undefined,
    mode: "read" | "live" = "live",
  ): Promise<Activation> {
    while (true) {
      this.#assertOpen();
      if (signal && isAbortSignalAborted(signal))
        throw new SyncError("CANCELLED", "query", "none", "query cancelled");
      const activation = mode === "read" ? this.#readable() : this.#activation;
      if (activation) return activation;
      const status = this.#status;
      if (status.state === "error" || status.state === "locked")
        throw status.error;
      const pending = this.#pending;
      if (!pending)
        throw new SyncError(
          "INTERNAL_ERROR",
          "client",
          "reset",
          "the session has no activation in flight",
        );
      // auth() and a replacement worker can both be waiting indefinitely.
      // Recheck the caller and the current epoch as soon as either changes.
      const wake = signal
        ? AbortSignal.any([signal, this.#epoch.signal])
        : this.#epoch.signal;
      const interrupted: PromiseWithResolvers<void> = Promise.withResolvers();
      const resume = () => interrupted.resolve();
      wake.addEventListener("abort", resume, { once: true });
      try {
        await Promise.race([pending, interrupted.promise]);
      } finally {
        wake.removeEventListener("abort", resume);
      }
    }
  }

  #setStatus(status: SyncStatus): void {
    this.#status = status;
    this.#listeners.notify();
  }

  async #load(
    epoch: AbortSignal,
    rebuilding: boolean,
    retry?: Replan,
    reporting?: SyncError,
  ): Promise<void> {
    let activation: Activation | undefined;
    let changed: ReturnType<QueryFrames["install"]>;
    try {
      activation = await this.#activate(epoch, retry, reporting);
      // Private batches can advance the worker while it reads. Check the
      // answer and publish on the same turn, including any returning views.
      do {
        epoch.throwIfAborted();
        if (activation.failure !== undefined) throw activation.failure;
        if (!rebuilding) break;
        const frame = await this.#queries.prepare(activation, epoch);
        epoch.throwIfAborted();
        if (activation.failure !== undefined) throw activation.failure;
        if (activation.grant.expiresAt <= Date.now())
          throw new SyncError(
            "AUTHORIZATION_EXPIRED",
            "auth",
            "reset",
            "the replacement plan expired while preparing its queries",
          );
        changed = this.#queries.install(activation, frame);
      } while (!changed);
    } catch (error) {
      if (activation) void teardownActivation(activation);
      if (epoch.aborted) return;
      const again = workerNotLoaded(error)
        ? new Replan(activationError(error))
        : error;
      if (again instanceof Replan && !retry) {
        mark("artifact:replan");
        if (this.#previousServes) {
          this.#previousServes = false;
          this.#setStatus({ state: "initializing" });
        }
        if (epoch.aborted) return;
        return this.#load(epoch, rebuilding, again, reporting);
      }
      const reported = this.#rebuildOrReport(
        activationError(
          activation?.failure ??
            (error instanceof Replan ? error.error : error),
        ),
      );
      if (reported) {
        this.#retirePrevious();
        this.#settle(reported);
        if (passes(reported)) void this.#loadLater(epoch, reported);
      }
      return;
    }
    this.#recovering = undefined;
    this.#unanswered = 0;
    this.#activation = activation;
    if (!changed) this.#queries.rerun(activation, true);
    this.#retirePrevious();
    mark("ready");
    this.#setStatus({ state: "ready" });
    if (changed)
      for (const member of changed) {
        if (epoch.aborted) return;
        member.notify();
      }
    if (epoch.aborted) return;
    void this.#keepRenewing(activation);
    void this.#hideAtExpiry(activation);
  }

  /**
   * Loads again after an outage, or a preparation, that the load did not
   * outlast. The status stays `error` until the load succeeds or meets another
   * error, and `reset()`, `refresh()` and `close()` end the wait with the
   * epoch.
   */
  async #loadLater(epoch: AbortSignal, reporting: SyncError): Promise<void> {
    await delay(laterMs(reporting), epoch);
    if (epoch.aborted) return;
    this.#pending = this.#load(epoch, true, undefined, reporting);
  }

  /** The mount being served can go no further. */
  #streamFailed(error: SyncError): void {
    const reported = this.#rebuildOrReport(error);
    if (reported) this.#fail(reported);
  }

  /** Start recovery within the retry budget, or return the error to report. */
  #rebuildOrReport(error: SyncError): SyncError | undefined {
    const revoked = error.code === "AUTHORIZATION_REVOKED";
    const expired = error.code === "AUTHORIZATION_EXPIRED";
    if (!revoked && !expired && error.code !== "RESNAPSHOT_REQUIRED")
      return error;
    if (revoked) this.#eraseStoredRows();
    const now = Date.now();
    if (
      this.#rebuildWindowEndsAt === undefined ||
      now >= this.#rebuildWindowEndsAt
    ) {
      this.#rebuildWindowEndsAt = now + RESNAPSHOT_REBUILD_WINDOW_MS;
      this.#rebuilds = 0;
    }
    if (this.#rebuilds >= MAX_RESNAPSHOT_REBUILDS)
      return new SyncError(
        error.code,
        revoked || expired ? "auth" : "sync",
        "reset",
        `the ${revoked ? "revocation" : expired ? "expiry" : "snapshot"} rebuild did not reach a live cursor within ${MAX_RESNAPSHOT_REBUILDS} attempts in ${RESNAPSHOT_REBUILD_WINDOW_MS} ms; the client is not synchronized (${error.message})`,
        { cause: error },
      );
    this.#rebuilds += 1;
    if (revoked) this.#recovering = "revoked";
    else if (expired) this.#recovering ??= "expired";
    void this.#restart(revoked ? "revoked" : expired ? "expired" : "snapshot");
    return undefined;
  }

  /**
   * Reports a failure no rebuild will follow: as a lock when the session
   * lost its authorization, and as an error otherwise. An expired session has
   * no rows left on the page, so its queries report the error too.
   */
  #settle(error: SyncError): void {
    const reason = this.#lockReason(error);
    if (reason) this.#lock(reason, error);
    else if (
      this.#status.state !== "error" ||
      this.#status.error.message !== error.message
    ) {
      const epoch = this.#epoch.signal;
      this.#status = { state: "error", error };
      if (this.#recovering) this.#queries.discard(error);
      if (!epoch.aborted) this.#listeners.notify();
    }
  }

  #lockReason(error: SyncError): AuthorizationRecovery | undefined {
    // An expired session has no rows on the page, so only a refusal locks it:
    // any other failure says nothing about the user's access.
    if (this.#recovering === "expired" && error.scope !== "auth")
      return undefined;
    if (this.#recovering) return this.#recovering;
    if (error.code === "AUTHORIZATION_REVOKED") return "revoked";
    if (error.code === "AUTHORIZATION_EXPIRED") return "expired";
    return undefined;
  }

  /**
   * The session's authorization is gone and `auth()` could not replace it:
   * every subscription publishes the lock's error in place of its rows, every
   * facade call rejects with it, and only `reset()` leaves.
   */
  #lock(reason: AuthorizationRecovery, cause: SyncError): void {
    const activation = this.#activation;
    this.#eraseStoredRows();
    this.#recovering = undefined;
    const epoch = this.#nextEpoch();
    this.#activation = undefined;
    this.#pending = undefined;
    const error = new SyncError(
      reason === "revoked" ? "AUTHORIZATION_REVOKED" : "AUTHORIZATION_EXPIRED",
      "auth",
      "reset",
      `${reason === "revoked" ? "this session's authorization generation was revoked" : "this session's grant expired"} and auth() did not yield a grant the server accepts; the session is locked until reset() (${cause.message})`,
      { cause },
    );
    this.#status = { state: "locked", reason, error };
    this.#hideRows(error);
    this.#abandonPendingMutations(LOCKED_ABANDON_MESSAGE);
    if (!epoch.aborted) this.#listeners.notify();
    if (activation) void teardownActivation(activation);
  }

  #fail(error: SyncError): void {
    if (this.#lockReason(error)) {
      this.#settle(error);
      return;
    }
    const activation = this.#activation;
    this.#nextEpoch();
    this.#activation = undefined;
    this.#setStatus({ state: "error", error });
    this.#abandonPendingMutations(
      `the session failed before the canonical echo (${error.code}); the mutation may have committed`,
    );
    if (activation) void teardownActivation(activation);
  }

  /**
   * Adopts one published batch: the mount's new state, a re-run of every
   * subscribed query whose collection generation moved with it, and the
   * publication listeners, in that order, so a listener that reads a
   * subscription's `promise` joins the re-read. A batch confirming a write the
   * browser has not painted yet records the new state at once and adopts the
   * rest after the paint, and so does every batch behind it.
   */
  published(applied: ColumnarLivePublication): void {
    const activation = this.#activation;
    if (!activation) return;
    // The stream serving this mount is the only evidence that a rebuild
    // recovered anything.
    this.#rebuilds = 0;
    const batch = {
      activation,
      applied,
      publication: recordPublication(activation, applied),
    };
    const painting = this.#painting;
    if (
      painting &&
      (painting.held.length > 0 ||
        applied.acknowledgedMutationIds.some((mutationId) =>
          painting.mutationIds.has(mutationId),
        ))
    ) {
      painting.held.push(batch);
      return;
    }
    this.#adoptPublication(batch);
  }

  #adoptPublication({
    activation,
    applied,
    publication,
  }: PublishedBatch): void {
    for (const mutationId of applied.acknowledgedMutationIds)
      this.#confirmMutation(mutationId);
    this.#queries.rerun(activation);
    for (const listener of [...this.#publicationListeners]) {
      if (this.#activation !== activation) return;
      try {
        listener(publication);
      } catch (error) {
        reportObserverError(error);
      }
    }
  }

  /**
   * Renews the activation's plan before it expires, for as long as the
   * activation serves. A renewal that cannot succeed leaves the plan to
   * expire, and the change stream's expiry rebuilds the session as before.
   */
  async #keepRenewing(activation: Activation): Promise<void> {
    const { signal } = activation.renewal;
    let failures = 0;
    for (;;) {
      const at = nextRenewalAt(
        Date.now(),
        activation.grant.expiresAt,
        failures,
      );
      if (at === undefined) return;
      await waitUntil(at, signal);
      if (signal.aborted || this.#activation !== activation) return;
      // A timer the browser held back, as in a background tab, may fire past
      // the cutoff.
      if (Date.now() + RENEWAL_CUTOFF_MS >= activation.grant.expiresAt) return;
      const expiresAt = activation.grant.expiresAt;
      try {
        await this.#renew(activation, signal);
      } catch (error) {
        if (signal.aborted) return;
        if (!renewalRetryable(error)) {
          mark("plan:renewal-refused");
          return;
        }
      }
      // A grant `auth()` handed back unchanged renews nothing, so it counts
      // as a failure.
      failures = activation.grant.expiresAt > expiresAt ? 0 : failures + 1;
    }
  }

  /**
   * Asks for a plan that installs nothing and continues the mount from the
   * cursor it stands at, presenting the tables it holds and the proof of the
   * plan in force. A renewed plan replaces the plan id and scope token every
   * later change request and write sends.
   */
  async #renew(activation: Activation, signal: AbortSignal): Promise<void> {
    let auth: SyncAuth;
    try {
      auth = await requestGrant(this.#options.auth);
    } catch (error) {
      // The application's own grant endpoint may answer by the next attempt.
      throw new SyncError(
        "AUTH_FAILED",
        "auth",
        "retry",
        "auth() failed while renewing the plan",
        { cause: error },
      );
    }
    if (signal.aborted) return;
    const cursor = activation.cursor;
    const plan = await requestBootstrapPlan({
      fetch: this.#options.fetch,
      endpoint: this.#options.endpointUrl,
      bearerToken: auth.bearerToken,
      transport: artifactTransportProfile(),
      requiredTables: collectionRelations(this.#collections),
      memoryBudgetBytes: this.#options.memoryBudgetBytes,
      clientHeapReserveBytes: this.#options.clientHeapReserveBytes,
      clientInstanceId: this.#clientInstanceId,
      deviceId: this.#deviceId,
      signal,
      resident: {
        proof: activation.grant.residentStateProof,
        tables: activation.plan.tableIds,
        cursor,
      },
    });
    if (signal.aborted || this.#activation !== activation) return;
    checkRenewal(activation.plan, plan, cursor);
    const expiresAt = Date.parse(plan.expiresAt);
    this.#accepted = auth.bearerToken;
    if (expiresAt <= activation.grant.expiresAt) return;
    activation.grant = Object.freeze({
      planId: plan.planId,
      scopeToken: plan.authorization.scopeToken,
      expiresAt,
      residentStateProof: plan.nextResidentStateProof,
    });
    activation.live?.renew({
      planId: plan.planId,
      authorizationScopeToken: plan.authorization.scopeToken,
    });
    mark("plan:renewed");
  }

  /**
   * Requests the bootstrap plan, retrying a network failure or a server that
   * is away on `retryDelayMs`, and a `503 ARTIFACT_PREPARING` or
   * `SCHEMA_SUSPENDED` on the server's `Retry-After`, up to
   * `MAX_PREPARING_WAIT_MS` from the first such answer, while the status is
   * `preparing`. The bound is wall time, because a server may hold each
   * request open while it prepares. Any other answer is reported without a
   * second request, and so is a failure while the session is `reporting` one:
   * a preparation it already reported does not go back to `preparing`. A
   * grant that ended, which an `auth()` with a cache hands back for a second or
   * more after its plan did, goes back to `auth()` on the same delays, and so
   * does a revoked one.
   */
  async #requestPlan(
    bearerToken: string,
    transport: ReturnType<typeof artifactTransportProfile>,
    epoch: AbortSignal,
    adopted: Promise<Response> | undefined,
    newestCut: boolean,
    reporting: SyncError | undefined,
  ): Promise<BootstrapPlan> {
    let preparingSince: number | undefined;
    let failingSince: number | undefined;
    // An adopted request is the first attempt; every later one is the
    // session's own.
    let first = adopted;
    for (let attempt = reporting ? Infinity : 0; ;) {
      try {
        const response = first;
        first = undefined;
        const plan = response
          ? await readBootstrapPlan(response, this.#options.endpointUrl)
          : await requestBootstrapPlan({
              fetch: this.#options.fetch,
              endpoint: this.#options.endpointUrl,
              bearerToken,
              transport,
              // The server resolves each relation to the table id its plan names.
              requiredTables: collectionRelations(this.#collections),
              memoryBudgetBytes: this.#options.memoryBudgetBytes,
              clientHeapReserveBytes: this.#options.clientHeapReserveBytes,
              clientInstanceId: this.#clientInstanceId,
              deviceId: this.#deviceId,
              held: newestCut ? undefined : this.#held(),
            });
        if (!epoch.aborted) this.#accepted = bearerToken;
        return plan;
      } catch (thrown) {
        const revoked = thrown instanceof GrantRevokedError;
        const ended =
          revoked ||
          (this.#recovering === "expired" &&
            bearerToken === this.#accepted &&
            (thrown instanceof PlanEndedError ||
              (thrown instanceof SyncError && thrown.code === "AUTH_FAILED")));
        const error = ended
          ? new AuthUnavailableError(
              new Error(
                `it returned ${revoked ? "a grant the application revoked" : "the grant that ended"}`,
                { cause: thrown },
              ),
            )
          : thrown;
        if (error instanceof AuthUnavailableError) this.#countUnanswered(error);
        if (error instanceof ArtifactPreparingError) {
          if (reporting instanceof ArtifactPreparingError) throw error;
          // The server's schedule, not an attempt of ours: waiting out an
          // artifact the server is publishing does not consume the budget for
          // a service that is not answering at all.
          failingSince = undefined;
          preparingSince ??= Date.now();
          if (
            Date.now() - preparingSince + error.retryAfterMs >
            MAX_PREPARING_WAIT_MS
          )
            throw error;
          epoch.throwIfAborted();
          this.#setStatus({ state: "preparing" });
          await delay(error.retryAfterMs, epoch);
          epoch.throwIfAborted();
          continue;
        }
        failingSince ??= Date.now();
        const delayMs = retryDelayMs(error, attempt, failingSince);
        attempt += 1;
        if (delayMs === undefined) throw error;
        await delay(delayMs, epoch);
        epoch.throwIfAborted();
        if (ended) ({ bearerToken } = await this.#grant(epoch, false));
      }
    }
  }

  /** Locks an expired session, by what it throws, once enough calls failed. */
  #countUnanswered(error: SyncError): void {
    if (this.#recovering !== "expired" || navigator.onLine === false) return;
    this.#unanswered += 1;
    if (this.#unanswered < MAX_EXPIRED_ASKS) return;
    throw new SyncError("AUTH_FAILED", "auth", "reset", error.message, {
      cause: error,
    });
  }

  /**
   * A grant for one load. An `auth()` that gives none is asked again on the
   * bootstrap's schedule, and by a rebuild whose rows are still on the page
   * for as long as they are. A session whose grant expired asks
   * `MAX_EXPIRED_ASKS` times over its loads before it locks, not counting the
   * calls of a browser that is offline. After a revocation, `auth()` has one
   * call.
   */
  async #grant(epoch: AbortSignal, once: boolean): Promise<SyncAuth> {
    let failingSince: number | undefined;
    for (let attempt = 0; ; attempt += 1) {
      try {
        const auth = await requestGrant(this.#options.auth);
        if (!epoch.aborted && auth.bearerToken !== this.#accepted)
          this.#unanswered = 0;
        return auth;
      } catch (error) {
        epoch.throwIfAborted();
        if (!(error instanceof AuthUnavailableError)) throw error;
        this.#countUnanswered(error);
        if (once || this.#recovering === "revoked") throw error;
        failingSince ??= Date.now();
        const delayMs =
          retryDelayMs(error, attempt, failingSince) ??
          (this.#shown ? laterMs(error) : undefined);
        if (delayMs === undefined) throw error;
        await delay(delayMs, epoch);
        epoch.throwIfAborted();
      }
    }
  }

  /**
   * One load, from `auth()` to a mount on the plan's fence. One that starts
   * while the session is `reporting` an outage asks for the plan once, starts
   * its workers only for a server that answers, and takes a failing `auth()`
   * for the same outage.
   */
  async #activate(
    epoch: AbortSignal,
    retry?: Replan,
    reporting?: SyncError,
  ): Promise<Activation> {
    const started = this.#started;
    this.#started = undefined;
    mark("activate");
    let auth: SyncAuth;
    let transport: ReturnType<typeof artifactTransportProfile>;
    let adopted: Promise<Response> | undefined;
    try {
      transport = artifactTransportProfile();
      try {
        auth = await this.#grant(epoch, reporting !== undefined);
      } catch (error) {
        throw reporting && transient(error) ? reporting : error;
      }
      epoch.throwIfAborted();
      adopted = this.#adopt(started, auth.bearerToken, transport);
    } finally {
      if (started && adopted === undefined) discardStartedBootstrap(started);
    }
    const request = (): Promise<BootstrapPlan> => {
      mark("bootstrap:request");
      return this.#requestPlan(
        auth.bearerToken,
        transport,
        epoch,
        adopted,
        retry?.exhaustedCut !== undefined,
        reporting,
      );
    };
    const answered = reporting ? await request() : undefined;
    // The hashers load while the plan is requested. The epoch ending
    // terminates them at once: a load waiting for the engine worker to make
    // room for a chunk would otherwise hold them until the chunk's deadline.
    const hashers = new ArtifactHashers(this.#hasherFactory, hasherCount());
    const closeHashers = (): void => hashers.close();
    epoch.addEventListener("abort", closeHashers, { once: true });
    try {
      const plan = answered ?? (await request());
      return await this.#mount(epoch, plan, transport, hashers, retry);
    } finally {
      epoch.removeEventListener("abort", closeHashers);
      hashers.close();
    }
  }

  /**
   * The started request's response, if the session would have sent exactly
   * that request itself; it then takes the request's `clientInstanceId` and,
   * unless the application named one, its `deviceId`, which the server's
   * plan binds. If it would not, `undefined`, and the
   * session warns, naming the parameter but never its value, and sends its
   * own.
   */
  #adopt(
    started: StartedBootstrap | undefined,
    bearerToken: string,
    transport: ReturnType<typeof artifactTransportProfile>,
  ): Promise<Response> | undefined {
    if (!started) return undefined;
    const own = {
      url: bootstrapUrl(this.#options.endpointUrl).href,
      bearerToken,
      transportProfile: transport.name,
      protocolVersion: BOOTSTRAP_PROTOCOL_VERSION,
      requiredTables: collectionRelations(this.#collections),
      acceptedEncodings: transport.acceptedEncodings,
      memoryBudgetBytes: this.#options.memoryBudgetBytes,
      clientHeapReserveBytes: this.#options.clientHeapReserveBytes,
      deviceId: this.#options.deviceIdChosen
        ? this.#options.deviceId
        : started.parameters.deviceId,
    };
    const differing = differingBootstrapParameter(started.parameters, own);
    if (differing !== undefined) {
      mark("bootstrap:refused");
      console.warn(
        `@calque/client: the page started a bootstrap request whose ${differing} differs from the client's, so the client sends its own`,
      );
      return undefined;
    }
    this.#clientInstanceId = started.clientInstanceId;
    this.#deviceId = own.deviceId;
    mark("bootstrap:adopted");
    return started.response;
  }

  /**
   * The stored copy this load reads, or the writer that keeps the artifact
   * it downloads. Neither for a plan without a key, a client that keeps no
   * rows, a browser that cannot, or a store that failed: the load then
   * downloads the artifact as it would without one. The hint names the copy
   * read, or none.
   */
  async #storage(
    encoded: string | undefined,
    artifact: PlanArtifact,
    chunks: TrustedArtifactChunks | undefined,
  ): Promise<{ readonly copy?: StoredCopy; readonly writer?: RowWriter }> {
    const storage = await this.#lookUp(encoded, artifact, chunks);
    this.#store.hint(
      storage.copy && storage.keyId !== undefined
        ? { keyId: storage.keyId, decodedSha256: artifact.decodedSha256 }
        : undefined,
    );
    return storage;
  }

  /**
   * The decoded SHA-256 of the copy the page's cookie names, which the plan
   * request sends so that the server plans that cut while it keeps it; none
   * for a session that would not read it.
   */
  #held(): string | undefined {
    if (!this.#options.storeRows || !this.#store.available()) return undefined;
    return this.#store.heldCopy()?.decodedSha256;
  }

  async #lookUp(
    encoded: string | undefined,
    artifact: PlanArtifact,
    chunks: TrustedArtifactChunks | undefined,
  ): Promise<{
    readonly copy?: StoredCopy;
    readonly writer?: RowWriter;
    readonly keyId?: string;
  }> {
    if (
      !this.#options.storeRows ||
      encoded === undefined ||
      chunks === undefined ||
      !this.#store.available()
    )
      return {};
    const stored: StoredArtifact = {
      decodedSha256: artifact.decodedSha256,
      decodedBytes: artifact.decodedBytes,
      chunkBytes: chunks.bytes,
      chunkSha256: chunks.sha256,
    };
    const clears = this.#clears;
    try {
      const key = await this.#store.importKey(encoded);
      try {
        const copy = await this.#store.open(key, stored);
        if (copy) {
          mark("store:hit");
          // A clear since the lookup began erases the copy a hint would name.
          return clears === this.#clears
            ? { copy, keyId: key.keyId }
            : { copy };
        }
      } catch (error) {
        if (!(error instanceof StoredRowsError)) throw error;
        mark("store:failed");
        await this.#store.erase();
      }
      mark("store:miss");
      if (clears !== this.#clears) return {};
      const writer = this.#store.writer(key, stored);
      this.#storing.add(writer);
      return { writer };
    } catch {
      return {};
    }
  }

  /**
   * Commits what `writer` stored of the artifact whose decoded SHA-256 is
   * `decodedSha256`, now that its load has activated, unless
   * `clearStoredRows` dropped it meanwhile.
   */
  #keep(writer: RowWriter, decodedSha256: string): void {
    if (!this.#storing.has(writer)) return;
    writer.commit().then(
      (outcome) => {
        // A copy erased since it landed is named by no hint.
        if (this.#storing.delete(writer) && outcome.type === "committed")
          this.#store.hint({ keyId: writer.keyId, decodedSha256 });
        mark(
          outcome.type === "committed" ? "store:written" : "store:abandoned",
        );
      },
      () => this.#storing.delete(writer),
    );
  }

  async #mount(
    epoch: AbortSignal,
    plan: BootstrapPlan,
    transport: ReturnType<typeof artifactTransportProfile>,
    hashers: ArtifactHashers,
    retry?: Replan,
  ): Promise<Activation> {
    mark("bootstrap:plan");
    epoch.throwIfAborted();
    // The plan is bound to the generated collections before any byte is
    // requested: a drifted generated file never opens a mount.
    const {
      artifact,
      trusted,
      contract: planContract,
      enumLabels,
    } = bindColumnarPlan(this.#collections, plan);
    if (retry?.exhaustedCut === artifact.snapshotCursor) throw retry.error;
    // With no key configured, the mount refuses every barrier.
    const contract = this.#options.grantVerificationKey
      ? {
          ...planContract,
          revocationBarrierKey: this.#options.grantVerificationKey,
        }
      : planContract;
    if (plan.memory.minimumSafeBudgetBytes > this.#options.memoryBudgetBytes)
      throw new SyncError(
        "CAPACITY_EXCEEDED",
        "sync",
        "none",
        `the working set needs a memoryBudgetBytes of at least ${String(plan.memory.minimumSafeBudgetBytes)}; this client has ${String(this.#options.memoryBudgetBytes)}`,
      );
    const previous = this.#previous;
    if (previous) {
      if (
        previous.budgetBytes <=
          this.#options.memoryBudgetBytes -
            plan.memory.minimumSafeBudgetBytes &&
        previous.grant.expiresAt > Date.now() &&
        sameSourceAndScope(previous.plan, plan)
      ) {
        this.#previousServes = true;
        this.#setStatus({ state: "initializing", servingSnapshot: true });
        epoch.throwIfAborted();
      } else {
        this.#retirePrevious();
      }
    }
    const capacity = {
      capacityBytes: this.#options.memoryBudgetBytes,
      residentBytes: this.#previous?.budgetBytes ?? 0,
      standbyBytes: 0,
      safetyBytes:
        plan.memory.queryResultReserveBytes +
        plan.memory.catchUpReserveBytes +
        plan.memory.clientHeapReserveBytes,
    };
    // The worker loads while the artifact downloads, so that it does not wait
    // behind the last byte.
    const engine = new EngineWorkerClient(this.#workerFactory() as Worker);
    mark("worker:spawned");
    // The plan bound every table start to the artifact's snapshot cursor, and
    // the catch-up from there to the fence asks for its first batches now, so
    // that its round trip overlaps the stored copy lookup as well as the open.
    const snapshotCursor = encoder.encode(artifact.snapshotCursor);
    // The change stream names every table the artifact serves, those the
    // page reads and those it ignores.
    const tableIds = artifact.tables;
    const changeRequest: ColumnarLiveRequestOptions = {
      endpoint: plan.changeStream.endpoint,
      planId: plan.planId,
      authorizationScopeToken: plan.authorization.scopeToken,
      tableIds,
      clientInstanceId: this.#clientInstanceId,
      deviceId: this.#deviceId,
      cursor: snapshotCursor,
      activationFence: {
        cursor: encoder.encode(plan.changeStream.throughCursorInclusive),
        tableStarts: tableIds.map((tableId) => ({ tableId, snapshotCursor })),
      },
      maxBatchBytes: plan.changeStream.maxBatchBytes,
      longPollTimeoutMs: plan.changeStream.longPollTimeoutMs,
      // The server sends a barrier body only to a poll that says it can
      // authenticate one.
      acceptRevocationBarrier: this.#options.grantVerificationKey !== undefined,
      ...(this.#options.fetch ? { fetch: this.#options.fetch } : {}),
    };
    const catchUp = new AbortController();
    const sent = sendCatchUp(changeRequest, catchUp.signal);
    if (sent) mark("catch-up:sent");
    const { copy, writer } = await this.#storage(
      plan.storedRowsKey,
      artifact,
      trusted.chunks,
    );
    // A hasher failing or the worker refusing a chunk ends the download,
    // every hasher and the engine worker, and the load reports that, not the
    // cancelled read.
    const download = new AbortController();
    // The hashers take each chunk's digest as it downloads and pass the
    // chunk on to the worker, which compares the digest with the plan's; it
    // reads no byte of a chunk before the chunk has matched, and releases
    // nothing until every chunk has.
    const receiving = engine.receive(
      trusted,
      hashers,
      capacity,
      plan.memory.queryResultReserveBytes,
      download.signal,
      contract,
      enumLabels,
      writer?.port,
    );
    // The decoder worker of the response being read, when the plan selected
    // `brotli-large-window` or `packed-brotli-large-window`. No other plan
    // spawns one.
    let decoder: ArtifactDecoder | undefined;
    let refusal:
      { readonly error: unknown; readonly ofRows: boolean } | undefined;
    const refuse = (error: unknown, ofRows = !workerNotLoaded(error)): void => {
      refusal ??= { error, ofRows };
      download.abort();
      hashers.fail(error);
      decoder?.close();
    };
    hashers.failed.catch((error: unknown) => refuse(error));
    receiving.opened.catch((error: unknown) => refuse(error));
    let activation: Activation | undefined;
    const live = new ColumnarLiveSession(engine, {
      ...changeRequest,
      ...(sent ? { sent } : {}),
      // A new mount has no optimistic writes until it is published.
      pendingMutationIds: () => activation?.state.pendingMutationIds ?? [],
      onPublished: (applied) => {
        if (!activation) throw new Error("change applied before open");
        if (this.#activation === activation) this.published(applied);
        else recordPublication(activation, applied);
      },
      onFailed: (error) => {
        // Until then, `session.live` ends the load.
        if (!activation) return;
        if (this.#activation !== activation) {
          activation.failure = error;
          activation.engine.close();
          return;
        }
        this.#streamFailed(activationError(error));
      },
    });
    // A signed revocation, or a catch-up past its limit, ends the load at
    // once. Any other failure waits for the artifact's checks: a plan
    // that names another scope's artifact fails its change request too,
    // and the load must report the artifact.
    live.live.catch((error: unknown) => {
      if (catchUp.signal.aborted) return;
      if (error instanceof CatchUpLimitError)
        refuse(
          new Replan(activationError(error), artifact.snapshotCursor),
          false,
        );
      else if (activationError(error).code === "AUTHORIZATION_REVOKED")
        refuse(error, false);
    });
    if (sent) live.start();
    const abandon = (): void => {
      download.abort();
      decoder?.close();
      catchUp.abort();
      live.stop();
    };
    epoch.addEventListener("abort", abandon, { once: true });
    try {
      // The epoch may have ended while the store was looked up, before the
      // listener above could hear it.
      epoch.throwIfAborted();
      const chunkBytes = trusted.chunks?.bytes;
      if (chunkBytes === undefined)
        throw new Error("the plan names no chunk digests");
      const handed: HandedChunks = { count: 0, last: undefined };
      // A stored copy that fails to read is erased, and the download below
      // takes over from the first chunk it did not hand over.
      let read = false;
      if (copy) {
        try {
          await sendStoredArtifact(
            copy,
            trusted.chunks?.sha256.length ?? 0,
            hashers,
            receiving,
            handed,
          );
          read = true;
        } catch (error) {
          copy.release();
          if (refusal || !(error instanceof StoredRowsError)) throw error;
          mark("store:failed");
          await this.#store.erase().catch(() => undefined);
        } finally {
          copy.release();
        }
      }
      const { encoding, encodedBytes } = artifact.selectedRepresentation;
      const decoded =
        encoding === "brotli-large-window" ||
        encoding === "packed-brotli-large-window"
          ? encoding
          : undefined;
      // A request or a body the network cut, or that met a server that is
      // away, is asked for again on the bootstrap's schedule, and the chunks
      // it already delivered are kept.
      // Each response that adds a chunk starts the schedule again, so a slow
      // download outlasts any number of cuts while it gets further.
      // A 401 or a 404 asks for a new plan. Any other answer from the server,
      // and a refusal, stays final.
      let failingSince: number | undefined;
      let reached = handed.count;
      for (let attempt = 0; !read; attempt += 1) {
        // A refusal that arrives while the load waits out a delay ends the
        // wait, and the load ends here instead of asking again.
        if (refusal) throw refusal.error;
        try {
          if (decoded) {
            // Spawned before the request, so the worker loads while the
            // artifact is requested, and again for each response: a decoder
            // reads one body from its first byte.
            const spawned = new ArtifactDecoder(this.#decoderFactory, {
              decodedBytes: artifact.decodedBytes,
              chunkBytes,
              skipChunks: handed.count,
              packed: decoded === "packed-brotli-large-window",
            });
            decoder = spawned;
            mark("decoder:spawned");
            spawned.failed.catch((error: unknown) => {
              refuse(artifactBodyRefusal(error, decoded));
            });
          }
          mark("artifact:request");
          const response = await fetchArtifact(
            this.#options.fetch,
            transport,
            artifact,
            DIRECT_COLUMNAR_ARTIFACT_MEDIA_TYPE,
            download.signal,
          );
          mark("artifact:response");
          if (decoder && decoded)
            await sendDecodedArtifact(
              response,
              decoded,
              encodedBytes,
              artifact.decodedBytes,
              chunkBytes,
              decoder,
              hashers,
              receiving,
              handed,
            );
          else
            await sendArtifact(
              response,
              artifact.decodedBytes,
              chunkBytes,
              hashers,
              receiving,
              handed,
            );
          break;
        } catch (error) {
          // The decoder served this response and no other.
          decoder?.close();
          decoder = undefined;
          // The server no longer honours the plan's capability, so the load
          // goes back to `auth()` and the bootstrap, which refuses a revoked
          // grant before it names any URL.
          if (error instanceof ArtifactCapabilityError) throw new Replan(error);
          if (handed.count > reached) {
            reached = handed.count;
            attempt = 0;
            failingSince = undefined;
          }
          failingSince ??= Date.now();
          const delayMs = retryDelayMs(error, attempt, failingSince);
          if (refusal || delayMs === undefined || !transient(error))
            throw error;
          // The artifact URL's capability is good for as long as the plan
          // is. A retry that would go out at or after that goes back to the
          // bootstrap instead.
          if (Date.now() + delayMs >= Date.parse(plan.expiresAt))
            throw new Replan(error);
          // A harness keeps the first mark of each name, so this mark and
          // `artifact:replan` show that the load asked again.
          mark(`artifact:retry:${attempt + 1}`);
          await delay(delayMs, download.signal);
          epoch.throwIfAborted();
        }
      }

      let state: ColumnarMountState;
      try {
        state = (await Promise.race([receiving.opened, hashers.failed])).state;
        mark("open:done");
      } finally {
        hashers.close();
      }
      // A mount opened anywhere but the artifact's cut cannot run the plan's
      // catch-up.
      if (!state.cursor || !equalBytes(state.cursor, snapshotCursor))
        throw new SyncError(
          "INTEGRITY_FAILED",
          "sync",
          "reset",
          "the mount opened away from the artifact's snapshot cursor",
        );
      // What each collection's mutations encode against, fixed here so a
      // reset cannot encode one activation's row against another's schema.
      const tables = new Map<string, MutationTable>();
      for (const descriptor of this.#collections) {
        const schema = trusted.schema.tables.find(
          ({ name }) => name === descriptor.id,
        );
        const binding = contract.tables.find(
          ({ collection }) => collection === descriptor.id,
        );
        if (schema && binding)
          tables.set(descriptor.id, { descriptor, schema, binding });
      }
      // The change stream catches up from the snapshot cursor to the
      // activation fence, and the activation resolves only once the mount
      // stands on the fence, so the artifact's cut is never read as live
      // state.
      activation = {
        engine,
        budgetBytes: plan.memory.minimumSafeBudgetBytes,
        state,
        cursor: artifact.snapshotCursor,
        failure: undefined,
        live: undefined,
        grant: Object.freeze({
          planId: plan.planId,
          scopeToken: plan.authorization.scopeToken,
          expiresAt: Date.parse(plan.expiresAt),
          residentStateProof: plan.nextResidentStateProof,
        }),
        plan: renewablePlan(plan),
        renewal: new AbortController(),
        tables,
      };
      epoch.throwIfAborted();
      activation.live = live;
      if (live.status.failure === null) live.start();
      await live.live;
      if (writer) this.#keep(writer, artifact.decodedSha256);
      return activation;
    } catch (error) {
      catchUp.abort();
      live.stop();
      if (writer) {
        writer.abandon();
        this.#storing.delete(writer);
      }
      // Rows the stored copy handed over that the worker refused, or that
      // opened away from the artifact's cut, are not kept for the next load.
      if (
        copy &&
        (refusal?.ofRows ||
          (error instanceof SyncError && error.code === "INTEGRITY_FAILED"))
      )
        await this.#store.erase().catch(() => undefined);
      engine.close();
      throw refusal ? refusal.error : error;
    } finally {
      epoch.removeEventListener("abort", abandon);
      // A copy holds the store's lock shared, which an erasure waits for.
      copy?.release();
    }
  }
}

function executionBounds({
  maxRows,
  maxBytes,
}: SealedQueryRunOptions): QueryExecutionOptions {
  return {
    ...(maxRows === undefined ? {} : { maxRows }),
    ...(maxBytes === undefined ? {} : { maxBytes }),
  };
}

function untilAborted(work: Promise<void>, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    const abort = (): void =>
      reject(
        new SyncError("CANCELLED", "mutation", "none", "catchUp cancelled"),
      );
    signal.addEventListener("abort", abort, { once: true });
    if (isAbortSignalAborted(signal)) abort();
    work
      .then(resolve, reject)
      .finally(() => signal.removeEventListener("abort", abort));
  });
}
