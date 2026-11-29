/** What the backend answers a command with; the browser's client reads it. */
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
  | { readonly outcome: "retry" }
  | { readonly outcome: "stale" }
);

/**
 * Thrown by a command to refuse it: its transaction rolls back, and the page
 * gets `code` and `message` with the rows it showed before.
 */
export class CommandRejected extends Error {
  readonly code: string;

  constructor(code: string, message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "CommandRejected";
    this.code = code;
  }
}

export interface ExecuteCommandOptions<Transaction> {
  /** The id of the user the request was authenticated as. */
  readonly principal: string;
  /**
   * Runs `work` in one transaction, which commits once `work` resolved and
   * rolls back when it rejects.
   */
  readonly transaction: (
    work: (transaction: Transaction) => Promise<void>,
  ) => Promise<unknown>;
  /**
   * Returns what this statement does in the transaction, with `request` and
   * `principal` as its parameters:
   *
   *     SELECT calque_commands.accept($1::text::jsonb, $2::text)
   */
  readonly accept: (
    transaction: Transaction,
    request: string,
    principal: string,
  ) => Promise<boolean>;
  /**
   * The commands by name. Each checks the input and that the user may run
   * it, and writes in the transaction.
   */
  readonly commands: Readonly<
    Record<
      string,
      (transaction: Transaction, input: unknown) => Promise<unknown>
    >
  >;
}

/**
 * Executes the command a page sent, at most once however often the page
 * resends it, and returns the answer for the page. Throws what the database
 * or the command threw when the transaction's outcome is unknown or the
 * failure is not the command's; the page then sends the command again.
 */
export async function executeCommand<Transaction>(
  request: unknown,
  options: ExecuteCommandOptions<Transaction>,
): Promise<CommandAnswer> {
  const { principal, commands } = options;
  if (typeof principal !== "string" || principal === "")
    throw new TypeError("principal must be a non-empty string");
  const { mutationId, command, input } = Object(request) as Readonly<
    Record<string, unknown>
  >;
  if (typeof mutationId !== "string")
    throw new TypeError("the request is not a command's");
  const answer = { protocol: 1, mutationId } as const;
  const rejected = (code: string, message: string): CommandAnswer => ({
    ...answer,
    outcome: "rejected",
    code,
    message,
  });
  const run =
    typeof command === "string" && Object.hasOwn(commands, command)
      ? commands[command]
      : undefined;
  if (!run)
    return rejected(
      "calque_unknown_command",
      "the backend has no command of this name",
    );

  const requestJson = JSON.stringify(request);
  let step: "accept" | "run" | "commit" | undefined;
  let refusal: CommandRejected | undefined;
  try {
    await options.transaction(async (transaction) => {
      step = "accept";
      refusal = undefined;
      const accepted = await options.accept(
        transaction,
        requestJson,
        principal,
      );
      if (typeof accepted !== "boolean")
        throw new TypeError(
          "accept must return the boolean calque_commands.accept returned",
        );
      step = "run";
      if (accepted)
        try {
          await run(transaction, input);
        } catch (error) {
          if (error instanceof CommandRejected) refusal = error;
          throw error;
        }
      step = "commit";
    });
  } catch (error) {
    if (refusal) return rejected(refusal.code, refusal.message);
    const states = sqlStates(error);
    if (states.some((state) => state === "40001" || state === "40P01"))
      return { ...answer, outcome: "retry" };
    if (step !== "accept") throw error;
    if (states.includes("CQ003")) return { ...answer, outcome: "stale" };
    if (states.includes("CQ001"))
      return rejected(
        "calque_mutation_mismatch",
        "the mutation id belongs to another request",
      );
    if (states.some((state) => state.startsWith("22")))
      return rejected(
        "calque_invalid_request",
        "the request is not a command, or jsonb cannot hold its input",
      );
    if (states.some((state) => UNAVAILABLE.has(state)))
      throw new Error(
        "the database role may not call calque_commands.accept; start calque serve with --command-role naming it",
        { cause: error },
      );
    throw error;
  }
  if (step !== "commit")
    throw new Error("transaction resolved before the command had run in it");
  return { ...answer, outcome: "accepted" };
}

/** No such schema, no such function, and no privilege on either. */
const UNAVAILABLE: ReadonlySet<string> = new Set(["3F000", "42883", "42501"]);

/** The codes of an error and of what drivers and query builders wrapped. */
function sqlStates(error: unknown): readonly string[] {
  const states: string[] = [];
  let current: unknown = error;
  for (let depth = 0; depth < 8 && current; depth += 1) {
    const { code, meta, cause } = Object(current) as {
      readonly code?: unknown;
      readonly meta?: unknown;
      readonly cause?: unknown;
    };
    for (const state of [code, (Object(meta) as { code?: unknown }).code])
      if (typeof state === "string") states.push(state);
    current = cause;
  }
  return states;
}
