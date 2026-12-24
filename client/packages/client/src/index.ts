export { createSyncClient } from "./client.js";
export type {
  Register,
  RegisteredCollections,
  RegisteredCommands,
  ExecuteOptions,
  GrantVerificationKey,
  SyncAuth,
  SyncClient,
  SyncClientCollections,
  SyncClientOptions,
  SyncPublication,
  SyncStatus,
} from "./client.js";
export type {
  CommandAnswer,
  CommandExecutor,
  CommandRequest,
} from "./command.js";
export { SyncError } from "./error.js";
export type { SyncErrorCode, SyncErrorScope, SyncRecovery } from "./error.js";
export type { LiveQueryResource, LiveQuerySnapshot } from "./resource.js";
export type { ClientSchema } from "./schema.js";
export { databaseDefault } from "./facade/database-default.js";
export type {
  DatabaseDefault,
  WithDatabaseDefaults,
} from "./facade/database-default.js";
export {
  and,
  contains,
  eq,
  gt,
  gte,
  ilike,
  inList,
  isNotNull,
  isNull,
  lt,
  lte,
  neq,
  not,
  or,
  startsWith,
} from "./facade/predicates.js";
export type { TextColumn, TextMatchOptions } from "./facade/predicates.js";
export type {
  CollectionDraft,
  CollectionDrafts,
  CollectionFacade,
  CollectionFacades,
  CollectionShape,
  CollectionShapes,
  GroupedQueryBuilder,
  JoinSource,
  JoinedColumns,
  ProjectedName,
  ProjectedRow,
  QueryBuilder,
  QueryJoinKind,
  QueryLiveOptions,
  QueryLiveWindowOptions,
  QueryNullPlacement,
  QueryOrderDirection,
  QueryPredicate,
  QueryRunOptions,
  QueryWindow,
  QueryWindowOptions,
  RowsOfQueries,
  RunnableQuery,
} from "./facade/types.js";
export { MutationSubmissionError } from "./mutation.js";
export type {
  MutationAccepted,
  MutationConflict,
  MutationResult,
  MutationRow,
  MutationState,
  MutationStatus,
  MutationSubmissionErrorCode,
} from "./mutation.js";
