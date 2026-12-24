# @calque/client

Calque's browser client. It syncs complete, authorized PostgreSQL collections
and queries them locally through typed facades. The
[repository README](../../../README.md) introduces Calque and shows the query
surface.

```sh
npm install @calque/client
```

## What a query returns

A filter treats NULL as a PostgreSQL WHERE clause does: a comparison with
NULL is unknown, so `neq("assignee", 7n)` and `not(gt("score", 0.3))` leave
out rows where that column is NULL, and `isNull` and `isNotNull` test for NULL.

`inList("parent_id", ids)` matches rows whose column equals any of `ids`, as
PostgreSQL's `parent_id = ANY(ids)` does. It is one predicate however long the
list: a query may carry up to 50,000 listed values and 4 MiB of them, apart
from the 64 KiB the rest of its specification may take, and the engine tests
each row against a hash set of them. Prefer it to
`or(...ids.map((id) => eq("parent_id", id)))`, which exceeds that
specification limit at a few hundred ids. A NULL column matches neither
`inList` nor `not(inList(...))`; an empty list matches no row, so its `not`
matches every row.

`contains("title", text)`, `startsWith("title", text)` and
`ilike("title", pattern)` match a text column as PostgreSQL's
`strpos(title, text) > 0`, `starts_with(title, text)` and `title ILIKE pattern`
do. `contains` and `startsWith` take the text as typed, so a search box passes
its value with nothing to escape, and `{ ignoreCase: true }` compares both
sides in lower case, as `strpos(lower(title), lower(text)) > 0` does. `ilike`
takes PostgreSQL's pattern: `%` for any run of characters, `_` for one, and
`\` before either or before itself. A pattern that ends in a lone `\` throws,
as PostgreSQL raises, and a text or a pattern takes at most 1,024 bytes of
UTF-8. A NULL column matches neither a text predicate nor its `not`. The
engine searches the column's bytes where it holds them, in the same slices as
any other filter, so a search over every row does not hold up live changes.
Lower case is each character's Unicode simple lower case, which is what
PostgreSQL gives under a libc UTF-8 collation such as `en_US.utf8` and under
`pg_c_utf8`; [Case in text predicates](../../../docs/postgresql.md#case-in-text-predicates)
lists where other collations differ.

An `int2` or `int4` column is a `number` in TypeScript and an `int8` one a
`bigint`. `sum` over any of the three is a `bigint`, as PostgreSQL's `sum`
over `int2` and `int4` is, and over a `float4` or `float8` column a `number`.

An enum column is a `string`. `orderBy`, `lt`, `lte`, `gt`, `gte`, `min` and
`max` order it as PostgreSQL does, in the order its type declares the labels.
A value added to the type after the page loaded orders after every label the
page knows, and such values among themselves by text, until the page loads
again.

`run()` returns the whole result or rejects with `RESULT_TOO_LARGE`, never part
of it. By default it rejects a result over 1,000 rows or 4 MiB;
`run({ maxRows, maxBytes })` raises those limits to at most 10,000 rows and
16 MiB. `window(offset, count)` reads up to 10,000 consecutive rows from
anywhere in a result of any size, together with the result's total row count.

Two `run()` calls may read on either side of a change. When one screen is
built from several queries, `runTogether` answers them all at one state, so no
transaction shows in one result and not in another:

```ts
const [tasks, labels] = await client.runTogether([
  client.db.tasks.query().where(eq("project_id", project)),
  client.db.labels.query().where(eq("project_id", project)),
]);
```

The rows come back in the order asked, with each query's own type. `maxRows`
and `maxBytes` bound each result on its own, and the call rejects when one
query does.

Live queries are re-read together, so when one change moves several of them,
a quick one is painted only once the slowest is ready. Under sustained writes,
a long query that has restarted three times runs to completion in one step,
and every change batch waits for it.

## Keeping a live query current

`subscribe()` returns a `LiveQueryResource`, the shape React's
`useSyncExternalStore` reads. On a query already live with the same options,
it returns that query's resource. While a listener is subscribed,
each change that moves the query's collections re-reads it; once the last
listener leaves, changes skip it until a listener returns.

`keep()` keeps the rows current while nobody listens, until the function it
returns is called, so a view the user opens later draws them on its first
render:

```ts
const counts = client.db.tasks.query().groupBy("done").count();
const release = counts.subscribe().keep();

// Once no view can show the counts any more:
release();
```

A kept query is read after the page has painted the changes that moved it, so
no paint of a change waits for it. Until its rows are those of the state the
rest of the page shows, `getSnapshot` answers `loading`, and a component that
subscribes then reads them in the page's next frame. A keep taken while a
component listens starts when the last listener leaves, and `keep()` on a
resource of a client that has closed does nothing. Each call to `keep()` takes
its own keep, and the query stays kept until every function it returned has
been called. A kept query is read again after every change that moves its
collections, so keep only the queries a view is likely to show next.

## Writes and errors

`insert`, `update` and `delete` show the change on the page at once, then call
`auth()` and send the change to the server. The call resolves once the server has committed it. The row
stays pending, as `client.mutationStatus(result.mutationId)` reports, until
the change comes back from PostgreSQL, which is when every other page sees it.

An insert carries every column, except that a column its collection's command
lists under `databaseDefaults` may be left to PostgreSQL:

```ts
import { databaseDefault } from "@calque/client";

await client.db.tasks.insert({
  id,
  title,
  created_at: databaseDefault(new Date().toISOString()),
});
```

The page shows the value given to `databaseDefault` until the stored row
arrives with the one PostgreSQL chose.

When no answer arrives, or the server answers that it is temporarily
unavailable, the client sends the same write again under the same mutation
id, up to four times: after 250 ms, 500 ms, 1 s and 2 s, or after the wait the
server asked for. The server answers a write it already committed from its
record of that id, so a resend never applies a write twice. An `auth()` that
rejects is called again on the same delays. Nothing was sent, so if it still
fails after them, the change leaves the page and the call rejects with
`MUTATION_REJECTED`. A page that closes loses the writes it has not sent.

A call that does not resolve rejects with a `MutationSubmissionError`. Its
`code` says what happened, and its `recovery` what can help:

| `code`                                 | What happened                                                                                                                         | The change on the page                                               | What to do                                                                                                                                         |
| -------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| `MUTATION_REJECTED`                    | The server found the input invalid, the grant does not allow the write, or `auth()` gave no grant to send it with. Nothing committed. | Removed                                                              | Fix the input or the grant; the same write fails the same way. After a failed `auth()`, whose message says the write was not sent, issue it again. |
| `MUTATION_CONFLICT`                    | The write conflicts with the rows PostgreSQL holds. Nothing committed. `error.conflict.kind` names the rule broken.                   | Removed                                                              | Show the current row and let the user decide.                                                                                                      |
| `MUTATION_AMBIGUOUS`, recovery `retry` | No decision reached the page through every resend. The write may have committed.                                                      | Kept                                                                 | `client.retryMutation(error.mutationId)` sends it again. Its change arriving from PostgreSQL also settles it.                                      |
| `MUTATION_AMBIGUOUS`, recovery `none`  | The client discarded the retry after a reset, rebuild, close or eviction.                                                             | An eviction keeps the optimistic change. A reset or close clears it. | Check the canonical rows before issuing another write.                                                                                             |
| `AUTH_FAILED`                          | The server refused the credentials, and the client stopped in `error`.                                                                | Kept until `reset()`                                                 | Get a new grant from `auth`, then `reset()`.                                                                                                       |

The client retains up to 64 undecided writes for retry. The 65th evicts the
oldest retry. Its optimistic change remains visible, and the change stream
can still confirm it. Check `client.mutationStatus(id)` before offering a retry
because the original error may predate a reset or eviction.

When PostgreSQL refused the write for a constraint, `error.conflict.kind` is
`constraint`, and `error.conflict.applicationPayload` holds the constraint's
name as UTF-8 when the constraint is the written table's own and reads only
columns Calque serves, a foreign key's referenced columns included, as the
catalog held it when Calque started. Otherwise the payload is empty, since a
constraint name can spell out a column the publication leaves out or a table
the page was never shown.

A write can also reject with a plain `SyncError` before anything is sent:
`CANCELLED` with recovery `retry` when a `reset()` or a rebuild overtook it, so
issuing it again is the retry, or the client's own error while its status is `error`,
`locked` or `closed`.

## Backend commands

`client.execute` has your backend execute a command: a write that checks more
than a grant can, or changes several tables. `optimistic` writes the rows the
page shows meanwhile, and `commandExecutor`, an option of `createSyncClient`,
sends the command:

```ts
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

It settles, resends and is confirmed as a write is, and a command the backend
refuses rejects with `MUTATION_REJECTED`, its code in `error.rejectionCode`.
[Backend commands](../../../docs/backend-commands.md) has both sides.

## Reading after your own route wrote

A route of your own backend can write a table Calque serves without a command.
Its answer and the change reach the page separately, so a read made right after
the answer can miss the write. Await `client.catchUp()` between the two:

```ts
await fetch("/api/issues/42/close", { method: "POST" });
await client.catchUp({ signal: AbortSignal.timeout(3_000) });
const issues = await client.db.issues.query().where(eq("id", 42)).run();
```

It resolves once the page holds every transaction PostgreSQL committed before
the call, whoever wrote it, and needs no write capability in the grant. Without
a `signal` it waits for as long as the client is starting or reconnecting. Each
request leaves one small row in `calque_internal`, and calls in flight at once
share requests, so put it after writes rather than before every read. A live
query needs none of this: it shows the change when it arrives.

## The grant verification key

In production, create the client with `grantVerificationKey`: the
`{ keyId, publicKey }` of the Ed25519 key your backend signs grants with, the
object `calque serve`'s `--grant-verification-key-env` reads. When the
application revokes or narrows a user's access, each affected page receives a
barrier the backend signed with that key. A client created with the key
verifies it, empties every subscription, ends each pending mutation as
ambiguous, and rebuilds from the next grant `auth()` returns. A client created
without it is refused at its next change request and rebuilds through `auth()`
without emptying its subscriptions first. `createSyncClient` throws on a
malformed key. [Revoking access](../../../docs/design/operations.md#revoking-access)
has the backend's side.

## Reading during a rebuild

When the server no longer retains the page's cursor, the client requests a
fresh snapshot. While `client.status.state === "initializing"` and
`client.status.servingSnapshot` is true, local queries can still read the
last authorized rows. Show that updates are paused. Writes wait for `ready`.

The client enables these reads only after the new plan confirms the same
source, schema and scope, and only while the previous grant is valid. Both
plans must fit in `memoryBudgetBytes` with no outstanding optimistic writes.
Otherwise queries wait for the replacement too. With the current server
reserves, the default 1 GiB budget takes this path. When a rebuild reports
`ready`, all subscribed views already reflect the replacement.

Calling `client.reset()` clears the previous rows immediately because
`auth()` may return a different user. It never serves the old snapshot.

## Keeping a page open past its grant

A plan ends one second before the grant that admitted it expires, so it lasts
at most 15 minutes. Two thirds into a plan's life, the client calls `auth()` and asks the server to
renew the plan for the rows it holds. The renewed plan downloads nothing: the
page keeps its rows, its pending writes and its subscriptions, and its status
stays `ready`. A renewal that fails on the network, on a server error, on an
`auth()` that rejects, or on a grant that expires no later than the last one is
sent again after 1, 5 and 15 seconds and then every 30, until 5 seconds before
the plan expires; then the page rebuilds from a fresh download, as it does
without renewal.

So `auth()` must return a fresh grant whenever the client asks. An `auth()`
that caches its grant until it expires renews nothing, and each time a grant
runs out its page shows `loading` for a few seconds and rebuilds.

An `auth()` that rejects is asked again, since the cause is usually the
network. A page that is still loading reports `error` after about 10 seconds
and goes on asking every few seconds.

A page shows rows only while their grant lasts. When it ends, on a page that
is offline or on a laptop that wakes up too, the rows leave the page within
5 seconds, the subscriptions go back to `loading`, and the client asks
`auth()` for a new grant. If that fails, the status becomes `error` after about
10 seconds, which is the moment to offer a sign-in, and the client goes on
asking every few seconds. The page comes back by itself when `auth()` answers.
After 60 failed calls in a row, about five minutes, the status becomes `locked`
and the client erases the rows it kept for the next visit; only
`client.reset()` leaves that state. A call that hands back the grant that ended
counts as failed, and calls made while the browser is offline do not count. An
outage of calque alone never locks a page.

A page locks at once when the server refuses a new grant, and after a
revocation when one call to `auth()` fails.

A call to `auth()` has 30 seconds, and one that takes longer counts as
rejected. So do not make it wait for a person to sign in: throw, and call
`client.reset()` once they have.

## Rows kept between visits

Once a page has loaded its working set, the client keeps a copy of it in the
browser's origin private file system, encrypted with AES-256-GCM, so that the
next visit reads it from disk instead of downloading it. The key comes with
each plan from the server and is never written to disk, so the copy opens only
for a page that holds a plan for the same rows. The server issues the same key
only while the rows, their scope and their authorization generation are
unchanged. The next visit checks every chunk against its plan, as it checks a
download, and then catches up from the copy's cursor. Each plan request names
the copy, and after the server cuts a new artifact it still plans the copy's
cut while the changes since it stay small, a quarter of the newest artifact's
size by default (`--recut-keep-ratio`), so the page reads its copy and catches
up from it. Past that, the page downloads the newest artifact and keeps it in
place of the old one. One working set is kept per origin. The page sets a
`calque-stored-rows` cookie on its origin naming the copy's key id, which says
nothing of the key, and its artifact's decoded SHA-256, so that the page's
starter and `renderBootstrap` can name the copy in their requests and
`renderBootstrap` can leave out the preload of an artifact the page will read
from disk.

The client erases the copy when a revocation barrier arrives, when the client
locks, when the copy fails to read, and when `clearStoredRows()` is called. An
application whose users share a browser calls `clearStoredRows()` at sign-out.
Create the client with `storeRows: false` to keep and read nothing; its
`clearStoredRows()` still erases what an earlier page kept. A server started
with `--no-stored-rows` sends no key, and its pages keep nothing. A browser
without the origin private file system, Web Locks or WebCrypto, or one where
writing fails, loads the page as it would without a copy.

## Starting the load early

`createSyncClient` starts loading as soon as it is called: it asks `auth` for
a grant and sends the bootstrap request without waiting for anything else.
Call it in the page's entry module and load the rest of the page with
`import()`. An entry that imports its UI statically evaluates every one of
those modules before its own body runs, and the request waits for all of
them. The incident-operations page's entry,
[`client/examples/incidents/src/main.ts`](../../examples/incidents/src/main.ts),
is written this way.

The request can leave before the client library has loaded. When the backend
that serves the page's HTML also issues its grant, it renders the connection
into the page as
`<script type="application/json" id="calque-connection">{"endpoint":"…","bearerToken":"…"}</script>`,
with `<` written as `\u003c`, and serves that HTML with
`Cache-Control: no-store`, since it carries a bearer. The endpoint can be a
path on the page's origin, such as `/_calque/`. The page's first module calls
`startBootstrap` from `@calque/client/bootstrap-start`, which imports nothing
else and reads the connection from the page:

```ts
import { startBootstrap } from "@calque/client/bootstrap-start";

startBootstrap({ requiredTables, memoryBudgetBytes });
```

The page creates its client from the same connection:

```ts
import { createSyncClient } from "@calque/client";
import {
  renderedConnection,
  startedAuth,
} from "@calque/client/bootstrap-start";

const client = createSyncClient({
  endpoint: renderedConnection().endpoint,
  auth: startedAuth(fetchGrant),
  schema,
  memoryBudgetBytes,
});
```

`renderedConnection()` throws if the page has no `calque-connection` element
holding a string `endpoint` and `bearerToken`. `startedAuth(refresh)` returns
an `auth` whose first call returns the rendered bearer, the one the started
request sent, and whose every later call returns `refresh()`. The client calls
`auth` again for each mutation, each reconnect and each plan renewal, after
the rendered grant may have expired, so `refresh` asks the backend for a
current one. On a page
without a rendered connection, the first call returns `refresh()` too.

`requiredTables` are the generated collections' source relations, as
`schema.table`. The bindings' renderer exports them from
`calque.start.generated.ts`, beside the bindings, a module that imports
nothing. A page may name fewer tables than its server
serves: the client reads the tables its bindings name and ignores the rest,
including their changes. A table the bindings name that the server does not
serve is still refused with `SCHEMA_MISMATCH`. The first client the page creates adopts the started request,
on its first activation, only if it would have sent the same request itself:
the same endpoint, the bearer its own `auth()` returns, the same tables,
memory budget and heap reserve, and the same `deviceId` if it was created
with one. If not, it cancels it, warns in the console naming the parameter
that differs (never its value), adds a `calque:bootstrap:refused` performance
mark, and sends its own. A started request names the `deviceId` the page
passes, else the device id the client keeps in `localStorage`. The started
request goes through the page's global `fetch`, so a page whose client
`fetch` changes the bootstrap request must not start one. A module's code runs
only once its whole static graph has loaded, so a starter in a chunk of its
own saves the client library's evaluation, not the scripts' round trip. An
application that fetches its grant with a request of its own after load gains
nothing from it. The Vite plugin's `bootstrap` option, under
[Bundling](#bundling), writes such a starter and gives it that chunk.

A starter inlined in the page's head sends the request as soon as the
document is parsed, while the page's scripts are still downloading.
`BOOTSTRAP_START_SCRIPT`, from the same subpath, is `startBootstrap` as the
text of a module script. It goes, as it is, between `<script type="module">`
and `</script>`, ahead of the page's own module scripts, which would hold it
until their graphs had loaded. Beside it, the page carries the client's
parameters as
`<script type="application/json" id="calque-bootstrap">{"requiredTables":[…],"memoryBudgetBytes":…}</script>`,
with `<` written as `\u003c`; the backend still renders `calque-connection`
with each response. Once the plan arrives, the starter also preloads the
artifacts it names, unless the page holds a stored copy of them, so that the
download does not wait for the page's scripts either; the client takes that
download. The script sends nothing unless both elements are there
and well formed, and it fills the same slot, so the page's first module can
still call `startBootstrap`: with the slot full, that call sends nothing. A
page with a Content-Security-Policy adds `BOOTSTRAP_START_SCRIPT_SHA256` to
`script-src`. A client created without `memoryBudgetBytes` takes the budget
and heap reserve in `calque-bootstrap`. The Vite plugin's `bootstrap` option writes the script and
that element, after Vite's own processing of the page, which would bundle an
inline module script and change the text the hash covers.

The backend that renders the page can send the request itself, before the
page reaches the browser. `renderBootstrap`, from
`@calque/client/bootstrap-render`, posts the request the page's client would
post and returns HTML for the page's head: a
`<link rel="preload" as="fetch" crossorigin="anonymous">` for each artifact
the plan names, and the plan as
`<script type="application/json" id="calque-plan">`. The browser starts
downloading the working set while it parses the head, and the client's own
download of the same URL is handed that request. The inline starter and
`startBootstrap` both take the plan from that element in place of sending a
request:

```ts
// The backend, for each page it renders:
const head = await renderBootstrap(
  { endpoint, bearerToken, requiredTables, memoryBudgetBytes },
  {
    acceptEncoding: request.headers["accept-encoding"],
    cookie: request.headers.cookie,
  },
);
```

The `cookie` is the page request's `Cookie` header. The request names the
copy the page's `calque-stored-rows` cookie names, and when the plan's
artifact is that copy, sealed under the plan's key, the head carries the plan
and no preload, since the page reads that copy instead of downloading it. A backend that leaves `cookie` out preloads the artifact on
every visit, and a returning page downloads it while it reads its copy.

A backend has no page to read a path against, so `renderBootstrap` takes the
endpoint as an absolute URL: for a connection that names `/_calque/`, it
passes that path on the page's origin.

The backend must pass the endpoint, bearer token and tables the page creates
its client with, and the budget and `deviceId` if the client names them; a
client created without `memoryBudgetBytes` takes the budget and heap reserve in
`calque-plan`, and one created without `deviceId` takes the plan's device,
which `renderBootstrap` creates when the backend names none. If any differs,
the client refuses the plan, sends its own request, and the browser downloads
the working set twice. It must also pass the `Accept-Encoding` of
the browser's request for the page: the server picks the artifact's coding
from that header, and the browser, not the backend, downloads the artifact.
`renderBootstrap` returns the empty string when its request fails, and also
for a plan that names the uncompressed artifact, which a proxy that rewrote
the header on its way to the backend would cause; the page then sends its
own request. The HTML now also carries the plan's artifact URLs, which are
capabilities, and stays `Cache-Control: no-store`. The backend's request
delays the document's first byte by its own round trip to the Calque server,
so it saves time only when the backend is close to that server.

## Browsers

The client does not look at the browser's name. Before it sends a request or
starts a worker, it checks for each API it calls: `Response`,
`ReadableStreamBYOBReader`, module workers (`new Worker(url, { type:
"module" })`), `crypto.subtle` and `crypto.randomUUID` (both secure contexts
only), `structuredClone`, `Promise.withResolvers` and
`String.prototype.isWellFormed`. A browser that lacks one gets
`UNSUPPORTED_BROWSER`, with the message naming it. The starter that
`startBootstrap` and `BOOTSTRAP_START_SCRIPT` give a page makes the same checks
and sends nothing in such a browser.

The bootstrap request names the two brotli encodings only where WebAssembly
compiles, which a Content-Security-Policy without `wasm-unsafe-eval` forbids.
The server picks `zstd` only when the browser's own `Accept-Encoding` names
it, and the identity encoding otherwise.

On 2026-11-14 the browser suites of this package, `@calque/worker` and
`@calque/react` passed in Playwright's Chromium 149, Firefox 151 and WebKit
26.5, and the demo page's reload scenario (`scripts/demo-reload-e2e.ts`)
passed against a `calque` built from the tree in Chromium 149 and Firefox 151.
Firefox and WebKit have no memory, GC, long-task or stable-paint
measurement, no real-device run and no alpha benchmark run, so the client
claims none of that for them.

## Bundling

Bundle the page; every page in this repository uses Vite. The client starts
its workers as `new Worker(new URL(…, import.meta.url), { type: "module" })`,
the form a bundler recognises and emits as a worker chunk of its own. Served
unbundled, the worker's bare `@calque/worker` import does not resolve and the
worker fails to load.

With Vite, add the plugin from `@calque/client/vite`:

```ts
import { calque } from "@calque/client/vite";
import { defineConfig } from "vite";

export default defineConfig({
  plugins: [calque({ bootstrap: { requiredTables, memoryBudgetBytes } })],
});
```

With no options, `calque()` builds the engine worker as an ES module, so its
dynamic imports stay separate chunks rather than putting the change-stream
decoder and the protobuf runtime on the cold-load path of every mount. It
starts the worker's entry chunk with V8's compile hint,
`//# allFunctionsCalledOnLoad`, so Chrome compiles the query engine while the
working set downloads instead of at the first query. `bootstrap` writes the
inline starter and its `calque-bootstrap` element into the page's head. It also
loads a module that calls `startBootstrap` with the same values ahead of the
page's own entry, from a chunk that holds it and the starter's modules, which
the entry chunk imports first. A client created without `memoryBudgetBytes`
takes the element's budget and heap reserve, so the page names its tables and
budget once, in its Vite config.

The plugin also keeps the typed bindings current. It renders
`calque.config.json` into `calque.generated.ts` and `calque.start.generated.ts`
beside it when `vite` starts, whenever the configuration changes, and before
`vite build`, and writes a file only when its render differs from it, so an
unchanged render reloads nothing. `bindings: { config, out }` names other
files, relative to Vite's root, and `bindings: false` turns this off. Until
`calque.config.json` exists, it renders nothing. A configuration that cannot
be rendered fails `vite build`; under `vite` it is logged and shown in Vite's
error overlay, and the last bindings stay until it renders again. The renderer
is `@calque/config`, an optional peer dependency that an application installs
as a dev dependency; without it, the plugin says so once and renders nothing.
Outside Vite, run `calque-bindings`, and in CI `calque-bindings --check`.

While Vite serves the page, with `vite` or `vite preview`, the plugin looks
for a `calque dev`: the one `CALQUE_LOCAL_SERVICE_ENDPOINT` and
`CALQUE_LOCAL_BEARER_TOKEN` name, or else the one whose `client.env`, which
`calque dev` writes into its state directory, is in the nearest `.calque-dev`
at or above Vite's root. It refuses an endpoint that is not
`http://127.0.0.1:<port>`, a malformed bearer, and one of the two variables
without the other. With one found, it proxies `/_calque/` to it and renders a
`calque-connection` naming `/_calque/` and a placeholder bearer into each
page. On `/v1/bootstrap`, `/v1/changes`, `/v1/mutations` and `/v1/catch-up`,
the proxy swaps the placeholder for `calque dev`'s bearer and drops any other, so the page
never holds the service's bearer. Without one, Vite logs a warning when it
starts.

`vite` is an optional peer dependency too: only `@calque/client/vite` imports
it, its types are Vite's, and its options are Vite 8's rolldown options. A
page built with another bundler does not install it, and sets that bundler's
equivalents of the worker format and the start chunk itself.
