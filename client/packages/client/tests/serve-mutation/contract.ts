/** Values Playwright reads from the two Chromium pages. */
export type ProjectRow = readonly [id: number, name: string, status: string];
export type TaskRow = readonly [
  id: number,
  title: string,
  done: boolean,
  projectId: number,
];

export interface VisibleRows {
  readonly projects: readonly ProjectRow[];
  readonly tasks: readonly TaskRow[];
}

export interface RecoveryFrame extends VisibleRows {
  readonly event: "return" | "ready" | "projects" | "tasks" | "descending";
  readonly descending: readonly TaskRow[];
}

export interface MutationRequestRecord {
  readonly url: string;
  readonly status: number | null;
  readonly failure: string | null;
}

export interface MutationAttempt {
  readonly settled: "accepted" | "refused";
  readonly state: string | null;
  readonly mutationId: string | null;
  readonly errorName: string | null;
  readonly errorCode: string | null;
  readonly errorMessage: string | null;
  readonly statusAtSettle: string | null;
  readonly settledAtEpochMs: number;
}

export interface CanonicalEcho {
  readonly mutationId: string;
  readonly observedAtEpochMs: number;
  readonly title: string | null;
}

export interface ServeMutationPageState extends VisibleRows {
  readonly state: "initializing" | "ready" | "error" | "closed";
  readonly failure: string | null;
  readonly publications: number;
  readonly facadeWrites: {
    readonly insert: boolean;
    readonly update: boolean;
    readonly delete: boolean;
  };
  readonly mutationRequests: readonly MutationRequestRecord[];
  readonly attempts: readonly MutationAttempt[];
  readonly mutationStatuses: readonly (readonly [string, string])[];
  readonly canonicalEchoes: readonly CanonicalEcho[];
  readonly taskPublications: number;
  readonly recoveryFrames: readonly RecoveryFrame[];
  readonly bootstrapPaused: boolean;
  readonly readDuringRebuild: readonly TaskRow[] | null;
  readonly snapshotRead: readonly TaskRow[] | null;
}

declare global {
  var __calqueServeMutationConfig:
    | {
        readonly endpoint: string;
        readonly grant: string;
        readonly deviceId: string;
        readonly role: string;
      }
    | undefined;
  var __calqueServeMutationState: () => ServeMutationPageState;
  var __calqueServeMutationUpdateTask: (
    id: number,
    title: string,
  ) => Promise<MutationAttempt>;
  var __calqueServeMutationRecover: {
    start(id: number, title: string): void;
    resnapshot(): Promise<void>;
    resume(): void;
  };
}
