import type { SyncClient, SyncPublication, SyncStatus } from "../client.js";
import { runTogether } from "../facade/query-builder.js";
import type { CollectionShapes } from "../facade/types.js";
import type { MutationStatus } from "../mutation.js";
import type { ColumnarSession } from "./session.js";

/** The frozen public client over one direct-columnar session. */
export function publicColumnarClient<Collections extends CollectionShapes>(
  session: ColumnarSession,
): SyncClient<Collections> {
  const client = {
    get status(): SyncStatus {
      return session.status;
    },
    subscribe: (listener: () => void) => session.subscribe(listener),
    subscribePublications: (listener: (publication: SyncPublication) => void) =>
      session.subscribePublications(listener),
    mutationStatus: (mutationId: string) =>
      session.mutations.status(mutationId),
    subscribeMutation: (mutationId: string, listener: () => void) =>
      session.mutations.subscribe(mutationId, listener),
    subscribeMutations: (listener: (status: MutationStatus) => void) =>
      session.mutations.subscribeAll(listener),
    execute: (name: string, input?: unknown, options?: unknown) =>
      session.execute(name, input, options),
    runTogether: (queries: unknown, options?: unknown) =>
      runTogether(session.port, queries, options),
    catchUp: (options?: { readonly signal?: AbortSignal }) =>
      session.catchUp(options),
    retryMutation: (mutationId: string) => session.mutations.retry(mutationId),
    refresh: (signal?: AbortSignal) => session.refresh(signal),
    reset: () => session.reset(),
    clearStoredRows: () => session.clearStoredRows(),
    close: () => session.close(),
    db: session.db,
  };
  return Object.freeze(client) as unknown as SyncClient<Collections>;
}
