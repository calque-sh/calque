# Backend commands

A page writes rows through `client.db`, and Calque runs those writes for a
grant that allows them. A write that validates across rows, checks a permission
the grant does not carry or changes several tables runs in your backend, as a
command. The page shows it at once, sends it to your backend, and confirms it
when the change comes back from PostgreSQL, as it does for a row it writes
itself.

## Declare the command

In `calque.config.json`:

```json
{
  "commands": [{ "id": "close-issue", "kind": "backend" }]
}
```

The id is lowercase letters and digits, with `.`, `_` or `-` between them. A
manifest may have backend commands and `crud` ones, and a collection needs no
`crud` command for a backend command to change it. The bindings type
`client.execute` by these ids.

Start the server with the PostgreSQL role your backend connects as:

```sh
calque serve --command-role app …
```

`serve` lets that role call one function, `calque_commands.accept`, and gives
it nothing else: its access to your tables is what you granted it. `calque dev`
takes the same flag. The backend must connect to the database Calque serves.

## Execute it in the backend

Give your backend a route that authenticates the request as your other routes
do and passes its body to `executeCommand`. With `pg`:

```ts
import { CommandRejected, executeCommand } from "@calque/grant/commands";
import { Pool, type PoolClient } from "pg";

const pool = new Pool();

export async function commands(request: Request): Promise<Response> {
  const user = await authenticate(request);
  const answer = await executeCommand(await request.json(), {
    principal: user.id,
    transaction: inTransaction,
    accept: async (client, command, principal) => {
      const { rows } = await client.query(
        "SELECT calque_commands.accept($1::text::jsonb, $2::text) AS accepted",
        [command, principal],
      );
      return rows[0].accepted;
    },
    commands: {
      "close-issue": (client, input) => closeIssue(client, user, input),
    },
  });
  return Response.json(answer);
}

async function inTransaction(work: (client: PoolClient) => Promise<void>) {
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
}

async function closeIssue(client: PoolClient, user: User, input: unknown) {
  const { id } = parseCloseIssue(input);
  const { rowCount } = await client.query(
    "UPDATE issues SET status = 'closed' WHERE id = $1 AND owner_id = $2 AND status = 'open'",
    [id, user.id],
  );
  if (rowCount === 0)
    throw new CommandRejected("not_open", "This issue is not open.");
  await client.query(
    "INSERT INTO issue_events (issue_id, kind) VALUES ($1, 'closed')",
    [id],
  );
}
```

`transaction` and `accept` are the two things your database driver does. In
another driver, keep the statement's two casts: a driver that learns a parameter
is `jsonb` may encode the text a second time.

- The request is the browser's. Your backend knows who sent it, and nothing in
  it says what that user may do: check the input and the permission in the
  command, as any route does.
- Do the work in the transaction you are given. A command runs at most once
  however often the page resends it, because its receipt commits with it. An
  email sent from inside it can go out for a transaction that rolls back.
- Throw `CommandRejected` to roll back and refuse. The page takes back the rows
  it showed and gets the code and message. Anything else the command throws
  becomes your route's error, and the page sends the command again.
- One transaction executes one command. Leave `synchronous_commit` alone after
  `accept`.
- Answer within 30 seconds, after which the page sends the command again.

## Execute it on the page

```ts
const client = createSyncClient({
  endpoint,
  auth,
  schema,
  commandExecutor: async (request, { signal }) => {
    const response = await fetch("/commands", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(request),
      signal,
    });
    if (!response.ok) throw new Error(`commands: ${response.status}`);
    return response.json();
  },
});

await client.execute(
  "close-issue",
  { id },
  {
    optimistic: (db) => {
      db.issues.update({ id }, { status: "closed" });
    },
  },
);
```

The input is JSON, so a `bigint` key travels as text. The request with its
input is at most 1 MiB.

`optimistic` writes the rows the page shows while the command is pending. It
takes any row of any collection, read-only ones included, and runs once, before
the command is sent. The rows your backend wrote replace them in one batch.
Without it the page changes nothing until then.

The call resolves once the backend accepted the command, and rejects with a
`MutationSubmissionError`:

| `code`                                 | What happened                                                                                                                                       |
| -------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| `MUTATION_REJECTED`                    | The backend refused it. `error.rejectionCode` and `error.message` are what it threw, or one of the codes below.                                     |
| `MUTATION_AMBIGUOUS`, recovery `retry` | No answer reached the page through four resends. `client.retryMutation(error.mutationId)` sends it again.                                           |
| `MUTATION_AMBIGUOUS`, recovery `none`  | The client can no longer resend it, after a `reset()`, a revocation, or `calque destroy` and a new enrolment. The rebuilt rows show whether it ran. |

The helper's own rejection codes are `calque_unknown_command`, for a name the
backend does not have, `calque_invalid_request`, for a request that is not a
command or an input `jsonb` cannot hold, such as text with a NUL character, and
`calque_mutation_mismatch`, for a mutation id another user or input has used.

`client.mutationStatus(id)` names the `command` and the `rows` it showed. A
command that changes no row the page holds is confirmed too.

## In another language

Call `calque_commands.accept(request jsonb, principal text)` first in the
transaction, with the body as the page sent it and the id of the user you
authenticated. It returns true for a command to run, and false for one that
already committed, whose transaction you commit without running it. Answer with
JSON holding `protocol`, `mutationId` as the request has it, and `outcome`:

| What happened                                              | `outcome`                             |
| ---------------------------------------------------------- | ------------------------------------- |
| The transaction committed                                  | `accepted`                            |
| The command refused, or `accept` raised `22023` or `CQ001` | `rejected`, with `code` and `message` |
| A serialization failure or a deadlock, `40001` or `40P01`  | `retry`                               |
| `accept` raised `CQ003`                                    | `stale`                               |

`CQ001` is a mutation id that belongs to another request, `CQ002` a second
command in one transaction, which is a defect in the backend, and `CQ003` a page
loaded before `calque destroy` enrolled the source again. When you do not know
whether the transaction committed, answer with an error status: the page sends
the command again, and `accept` says.
