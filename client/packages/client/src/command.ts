import { timeoutSignal } from "./abort-signal.js";
import { utf8ByteLengthAtMost } from "./limits.js";
import {
  freezeMutationResult,
  MutationSubmissionError,
  type MutationResult,
} from "./mutation.js";

/** The longest request, which `calque_commands.accept` bounds too. */
const MAX_COMMAND_REQUEST_BYTES = 1024 * 1024;
/** How long an executor may take before its command is resent. */
const COMMAND_TIMEOUT_MS = 30_000;

/** The answer to a command, as `@calque/grant/commands` makes it. */
export type CommandAnswer = {
  readonly protocol: 1;
  /** The request's `mutationId`. */
  readonly mutationId: string;
} & (
  | { readonly outcome: "accepted" }
  | {
      readonly outcome: "rejected";
      readonly code: string;
      readonly message: string;
    }
  /** The command did not run, and may under the same id. */
  | { readonly outcome: "retry" }
  /**
   * The page was loaded from an earlier enrollment of the source, so whether
   * the command ran can no longer be told.
   */
  | { readonly outcome: "stale" }
);

/**
 * What a `commandExecutor` sends the application's backend, as JSON, unchanged
 * each time the command is resent.
 */
export interface CommandRequest {
  readonly protocol: 1;
  readonly mutationId: string;
  /** The command's id in the configuration. */
  readonly command: string;
  /** `execute`'s input. */
  readonly input: unknown;
  readonly sourceEpoch: string;
  readonly authorizationGeneration: number;
  readonly policyHash: string;
  readonly scopeHash: string;
  readonly deviceId: string;
  readonly clientInstanceId: string;
}

/**
 * Sends a command to the application's backend and returns its answer. One
 * that throws, or takes 30 seconds, leaves the command undecided, and the
 * client resends it under the same id.
 */
export type CommandExecutor = (
  request: CommandRequest,
  options: {
    /** Aborted once the client stops waiting for this attempt. */
    readonly signal: AbortSignal;
  },
) => Promise<CommandAnswer>;

/** `execute`'s input as JSON, null when there is none. */
export function commandInputJson(input: unknown): string {
  let json: string | undefined;
  try {
    json = JSON.stringify(input ?? null);
  } catch (error) {
    throw new TypeError("a command's input must be JSON", { cause: error });
  }
  if (json === undefined) throw new TypeError("a command's input must be JSON");
  return json;
}

/** The request of a command with this input, as JSON. */
export function commandRequestJson(
  inputJson: string,
  request: Omit<CommandRequest, "input">,
): string {
  const json = `${JSON.stringify(request).slice(0, -1)},"input":${inputJson}}`;
  if (
    utf8ByteLengthAtMost(json, MAX_COMMAND_REQUEST_BYTES) >
    MAX_COMMAND_REQUEST_BYTES
  )
    throw new TypeError("a command's request must fit in 1 MiB of JSON");
  return json;
}

/** `optimistic` of `execute`'s options. */
export function sealOptimistic(
  options: unknown,
): ((db: Readonly<Record<string, object>>) => unknown) | undefined {
  if (options === undefined) return undefined;
  if (
    typeof options !== "object" ||
    options === null ||
    Reflect.ownKeys(options).some((key) => key !== "optimistic")
  )
    throw new TypeError("execute takes optimistic and no other option");
  const { optimistic } = options as { readonly optimistic?: unknown };
  if (optimistic !== undefined && typeof optimistic !== "function")
    throw new TypeError("optimistic must be a function");
  return optimistic as ReturnType<typeof sealOptimistic>;
}

/** Runs the executor once and reads its answer. */
export async function submitCommand(submission: {
  readonly executor: CommandExecutor;
  readonly requestJson: string;
  readonly mutationId: string;
  /** What a `retry` answer makes the client wait. */
  readonly retryAfterMs: number;
}): Promise<MutationResult> {
  const { mutationId } = submission;
  const timeout = timeoutSignal(COMMAND_TIMEOUT_MS);
  let answer: unknown;
  try {
    answer = await Promise.race([
      submission.executor(
        JSON.parse(submission.requestJson) as CommandRequest,
        Object.freeze({ signal: timeout.signal }),
      ),
      new Promise<never>((_resolve, reject) => {
        timeout.signal.addEventListener("abort", () => {
          reject(timeout.signal.reason as Error);
        });
      }),
    ]);
  } catch (error) {
    throw new MutationSubmissionError(
      mutationId,
      "MUTATION_AMBIGUOUS",
      "the command executor gave no answer; retryMutation resends it",
      { cause: error },
    );
  } finally {
    timeout.dispose();
  }
  return commandResult(mutationId, answer, submission.retryAfterMs);
}

function commandResult(
  mutationId: string,
  answer: unknown,
  retryAfterMs: number,
): MutationResult {
  const fields = Object(answer) as Readonly<Record<string, unknown>>;
  const { code, message } = fields;
  if (fields.protocol === 1 && fields.mutationId === mutationId)
    switch (fields.outcome) {
      case "accepted":
        return freezeMutationResult({
          mutationId,
          state: "awaiting_canonical_echo",
          message: "the application's backend committed the command",
        });
      case "rejected":
        if (typeof code !== "string" || typeof message !== "string") break;
        return freezeMutationResult({
          mutationId,
          state: "rejected",
          message,
          rejectionCode: code,
        });
      case "retry":
        return freezeMutationResult({
          mutationId,
          state: "retryable",
          message: "the application's backend asked for the command again",
          retryAfterMs: BigInt(retryAfterMs),
        });
      case "stale":
        throw new MutationSubmissionError(
          mutationId,
          "MUTATION_AMBIGUOUS",
          "the page was loaded from an earlier enrollment of the source; the rebuilt rows show whether the command ran",
          { recovery: "none" },
        );
    }
  throw new MutationSubmissionError(
    mutationId,
    "MUTATION_AMBIGUOUS",
    "the command executor's answer is not one; retryMutation resends the command",
  );
}
