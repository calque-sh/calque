# Changelog

Every `@calque` package, the `calque` binary and the
`ghcr.io/calque-sh/calque` image share one version, and each release below
covers all of them. Calque is alpha: a minor version may break
configurations, stored state and APIs, and its section says how.

## 0.8.0 (2026-12-24)

### Breaking

- `calque init --tenant-column` and `calque dev --tenant-column` refuse a table
  that references a tenant's table and has no tenant column, such as the comments
  of a task; every tenant used to read it whole. The refusal prints the statements
  that give its rows their tenant. Pass `--shared-table SCHEMA.TABLE` for a table
  every tenant may read whole, and run `calque inspect` again before `init`.

### Added

- `client.catchUp()` resolves once the page holds every transaction PostgreSQL
  committed before the call. Await it after one of your own routes wrote rows,
  before you read them again. It works with a grant that only reads, and
  `calque serve` now opens its writing connection for every manifest. A proxy
  that lists Calque's paths has to pass `/v1/catch-up`.
- The backend can end one person's access at once: post
  `mintSubjectRevocation(...)` from `@calque/grant`, or the output of
  `calque-grant revoke`, to `/v1/authorization/revocations`. Their pages load
  what `auth()` gives them next, and nobody else's page rebuilds. A page open
  while the server is upgraded loads its rows once more.
- `client.runTogether([...queries])` reads several queries at one state, so a
  screen built from more than one never shows half of a transaction. Its rows
  come back in the order asked, each with its query's own type.
- A grant may name several tenants: `{ text: ["workspace-1", "project-4"] }`
  gives a page the rows of both at one cursor, with writes to either. Lists hold
  1 to 64 values of an integer, `uuid` or `text` tenant column.
  `calque-grant mint` spells one `--attribute tenant_id=text[]:a,b`, and
  `calque dev` takes `--tenant` more than once. Each distinct set of tenants is
  prepared once and shared by every user who has it, and evicting a tenant drops
  every prepared set that holds it.
- `calque init` and `calque dev` take `--tenant-column` more than once, as
  `--tenant-column public.project=workspace_id` for a table whose tenant column
  has another name. A name or table the database does not have is refused, and
  `init` prints the tables it leaves shared by every tenant, so a table that
  holds one tenant's rows under another column name is not missed.
- A tenant column may be `text` or `varchar`, so an application whose ids are
  CUIDs, ULIDs or slugs can give each grant one tenant without changing them.
  Mint the grant with `{ text: "acme" }`, or
  `calque-grant mint --attribute tenant_id=text:acme`. The value is matched byte
  for byte, and is 1 to 256 bytes with no control character.

### Changed

- A row whose tenant column changes no longer makes every page that holds either
  tenant load its rows again: the pages it leaves receive a delete and those it
  enters an insert. Only when the update leaves out a value PostgreSQL stores out
  of line do the pages the row enters load again, and `docs/postgresql.md` gives
  a trigger that prevents it.
- `calque serve` exits and asks to be started again when another server retired
  the authorization generation while this one was starting.

### Fixed

- A page follows a row whose primary key changes. The row used to stay under its
  old key: the next change to it made the page download everything again, and a
  change to another row that took the old key could be shown on the wrong row.
- `calque serve` and `calque dev` start on a partitioned scope whose every table
  holds tenants' rows. They exited with `local snapshot table plan is invalid`
  unless one table was shared. A table plan that cannot be prepared now says why.

## 0.7.1 (2026-12-24)

### Security

- A page takes its rows down when their grant ends, even while it is offline.
  Before, a page that could not reach the server kept showing them. The
  subscriptions go back to `loading`, with `cleared: true` on the snapshot, until
  a new grant is accepted, and `useLiveWindow` drops the window it kept. It does
  so after a revocation and a `reset()` as well. An `auth()` that caches its grant
  now shows `loading` for a few seconds each time the grant runs out: return a
  fresh grant on every call.

  One failed `auth()` after a grant ended, as on a laptop that wakes up before
  its network does, no longer locks the page. The client asks again, and the
  status becomes `error` after about 10 seconds. The page locks after 60 failed
  calls in a row, about five minutes, not counting those made while the browser
  is offline.

### Changed

- A first visit decodes the rows changed since its artifact was cut while the
  artifact still downloads, so it paints sooner. A signed revocation that arrives
  during that download now ends the load at once instead of after the last byte.
- With an S3 object store, a first visit's plan and an artifact's publication
  wait for one round trip to the store, however many objects the artifact has.
- With an S3 object store, `calque serve` sends an artifact after one request to
  the store instead of two, so a first visit's download starts one store round
  trip earlier.
- The client's scripts are 10.7 KB smaller after brotli, 5.4 KB in the page and
  5.2 KB in the engine worker, and each spends about half as long evaluating its
  message schema. `@calque/protocol` now builds its descriptors from plain
  objects instead of parsing encoded ones.
- `calque serve` answers a first visit's plan with 2 round trips to PostgreSQL
  instead of 17, so visits that arrive together wait less for each other,
  most of all when PostgreSQL is on another machine.
- `calque serve` confirms what it has appended to the replication slot at most
  every 100 ms while transactions keep coming, instead of after every group, so
  a source committing 40 transactions a second costs it about 3 fewer round
  trips to PostgreSQL per transaction. The slot's `confirmed_flush_lsn` can
  trail the log by those 100 ms, and never passes it.
  If `synchronous_standby_names` on the source matches calque, as `*` does, each
  commit there can wait those 100 ms: name only your physical standbys.
- During a rebuild, `@calque/client` updates subscribed queries before reporting
  `ready`. Calling `reset()` clears previous rows immediately. While `status.state`
  is `initializing` and `status.servingSnapshot` is true, queries can read the
  last authorized snapshot and writes wait.
- A page that starts its bootstrap request before the client loads, with
  `BOOTSTRAP_START_SCRIPT`, `startBootstrap` or the Vite plugin's `bootstrap`
  option, now also starts the artifact's download as soon as the plan arrives,
  instead of once the page's scripts have loaded. The starter's text changed, so
  a page that names its hash in a Content-Security-Policy by hand needs the new
  `BOOTSTRAP_START_SCRIPT_SHA256`.
- An update re-reads only the live queries that read a column it changed. A page
  with many live queries spends less worker time on each change, and a component
  whose rows did not move is no longer rendered again.

### Fixed

- An `auth()` that hands back a cached grant in the grant's last second or two no
  longer locks the page and erases its stored rows. The client calls `auth()`
  again until it gives a new grant. A grant the server refuses without having
  accepted it before still locks an expired page at once.

  An expired page no longer locks when calque answers with a server error: it
  reports `error` and loads again.

  `useSuspenseLiveQuery` waits for the next rows after its own were cleared,
  instead of rendering again and again until they arrive.
- If a catch-up needs more than 16,384 batches, `@calque/client` uses the
  load's one retry with a fresh plan to request the newest snapshot. If it
  still cannot catch up within the limit, it reports `CAPACITY_EXCEEDED`.
- `@calque/client` detects a stalled catch-up or a batch past the activation
  cursor even when several batches arrive together. It stops reading error
  responses past 64 KiB, and a write that restarts the stream can no longer
  hide a failed batch.
- `calque serve` and `calque dev` can now catch up a page when updates to
  different columns of one row would exceed a change frame if combined, or
  when mutation acknowledgements need a separate batch.
- One `auth()` that fails no longer locks a page and erases its stored rows.
  When a page has to rebuild, `@calque/client` keeps the rows on screen while
  their grant lasts and calls `auth()` again. A page that is still loading calls
  it again too, reports `error` with `INTERNAL_ERROR` after about 10 seconds, and
  loads by itself once `auth()` answers. After a revocation, one failed `auth()`
  still locks the page.

  A call to `auth()` that has not settled for 30 seconds now counts as failed;
  before, it held the page forever. If your `auth()` waits for a person to sign
  in, make it throw instead, and call `client.reset()` after the sign-in.
- A page that loads while calque restarts behind a proxy waits for it.
  `@calque/client` asks again for a bootstrap or an artifact download answered
  429, 502, 503 or 504, for about 10 seconds or as `Retry-After` asks, up to 120
  seconds. It used to report `SERVER_ERROR` at the first one.
- An idle query's `getSnapshot()` now returns `loading` when its rows no
  longer match the other views on the page. A view that resubscribes during
  an update now receives the same version of a row as the other views.
- A page opened while the server is down loads by itself when the server comes
  back. After its first retries `@calque/client` still reports `error`, with
  `NETWORK_ERROR` or `SERVER_ERROR`, and then loads again about every 5 seconds,
  with a fresh `auth()` each time, until it reaches `ready` or meets another
  error. `useSyncStatus` and the live queries follow. An application that calls
  `refresh()` on a timer for this can stop.
- A page opened while calque takes more than two minutes to prepare its data, or
  while the source's schema is suspended, no longer stays failed until it is
  reloaded. `@calque/client` still reports `ARTIFACT_PREPARING` or
  `SCHEMA_SUSPENDED` after two minutes, then asks again every 4 to 6 seconds and
  moves to `ready` by itself.
- `@calque/client` keeps a write or backend command confirmed when its HTTP
  response arrives late or is lost. If PostgreSQL confirms it during a retry
  delay, the call resolves immediately without another request.
- `client.mutationStatus(id)` stops offering a retry when a reset, rebuild,
  close or eviction discards it. A late server refusal no longer overwrites
  the outcome recorded during a reset.
- A network change while the change stream's code or the brotli decoder's
  WebAssembly module loads no longer leaves the page in the `error` state. The
  change stream's code now comes with the client's own bundle and with its engine
  worker, which is two requests fewer on every load, and a decoder module that did
  not load starts the load over once.
- One stray 4xx from a proxy no longer stops a synced page. `@calque/client`
  retries a change request refused with a 4xx that does not come from calque for
  about half a minute. If every answer is one, it reports `SERVER_ERROR` with the
  status, as in `change request failed with HTTP 404`, and `refresh()` starts
  again. It used to report `INTEGRITY_FAILED` at the first one, with the message
  `artifact integrity verification failed`.
- A page no longer waits forever on a server that stops answering without closing
  the connection, as when a process freezes or a firewall drops an idle one.
  `@calque/client` gives up on a change stream after 10 seconds of silence past
  its wait, on an artifact download after 30 and on a bootstrap after 120, and
  asks again, keeping the rows and the parts of the artifact it already has.
- An artifact download on a slow connection no longer fails after six cuts in
  all. Each time it gets further, `@calque/client` starts counting again.
- A page whose network changes while a client worker's script loads, as when a
  phone leaves Wi-Fi, starts the load over once. The client used to stay in the
  `error` state until the page was reloaded.
- A write shows on the page before `auth()` answers. `@calque/client` called
  `auth()` first, so a slow token endpoint delayed every write on screen by as
  much, and a write made while the network was down never appeared.

  The client now shows the write, calls `auth()`, and sends it. An `auth()` that
  rejects is called again on the write's resend delays, about 4 seconds by
  default. If it still fails, the write leaves the page and the call rejects
  with a `MutationSubmissionError` whose code is `MUTATION_REJECTED` and whose
  message says the mutation was not sent; before, it rejected at the first
  failure with what `auth()` threw. A `reset()` that overtakes a write nobody
  has sent now ends its status as `rejected`.

## 0.7.0 (2026-12-07)

### Breaking

- The self-host composition now serves `calque serve` under `/_calque/` on the
  edge's origin and sends every other path to your application, by default a
  service named `app` on port 8080 (`CALQUE_SELFHOST_APP_UPSTREAM`); point the
  client's `endpoint` at `"/_calque/"`. The allowed origin now defaults to the
  edge's own and the public base URL to `/_calque/` on it
  (`CALQUE_SELFHOST_PUBLIC_BASE_URL`). The edge drops the `Cookie` header before
  it reaches the server, and deletes artifact capabilities from what it logs.
  A page whose `endpoint` is still `https://<host>/` now reaches the
  application's upstream and gets `502`. To keep calque on a host of its own,
  with your application served elsewhere, set `CALQUE_SELFHOST_ALLOWED_ORIGIN`
  to your application's origin and point the client's `endpoint` at
  `https://<calque's host>/_calque/`.
- `calque dev` and `calque serve` no longer answer HTTP/2 sent without TLS. A
  proxy that sent them HTTP/2 must send HTTP/1.1.

### Security

- `calque dev` and `calque serve` close a connection whose request head has not
  arrived whole within 10 s, counted on a new connection from its opening and on
  a kept-alive one from the head's first byte, and answer `408` to a request
  whose body has not arrived 30 s after it began to be read. A client sending a
  few bytes a minute no longer holds a connection and a request's place under
  `--max-inflight-requests` for good. An idle kept-alive connection stays open
  as before. With `RUST_LOG=info,pg_walstream=warn,calque::listen=debug`, each
  close on the head bound is logged with the peer's address.

### Added

- `LiveQueryResource.keep()` keeps a live query's rows current while no
  component listens to it, until the function it returns is called, so a
  component that subscribes it later draws its rows on its first render. The
  rows are read between the page's own reads, after the browser paints, and
  `getSnapshot` answers `loading` while they are not those of the state the
  rest of the page shows. An object written by hand to stand in for a
  `LiveQueryResource` needs a `keep` member.

### Changed

- `calque serve` and `calque dev` publish the brotli object a first visit
  downloads much sooner after a start. It is slightly larger, and the server's
  peak memory while it encodes is higher.
- Every response from `calque dev` and `calque serve`, errors and the metrics
  listener included, carries `X-Content-Type-Options: nosniff`, except the empty
  refusal of a request head that cannot be parsed.
- A page's insert, update or delete no longer restarts its change stream: the
  open stream confirms the write's echo, so changes from other writers keep
  arriving without a gap. A backend command still restarts it. Behind a proxy
  that sets its own CORS headers, expose `X-Calque-Registers-Writes`, or the
  page keeps restarting its stream on each write.

### Fixed

- A returning page reads the rows it kept between visits when the server has
  re-encoded their cut since, instead of downloading the whole artifact again.

## 0.6.0 (2026-12-06)

### Breaking

- A `MutationStatus` has `rows` in place of `collection` and `key`, because a
  command may change several. For a row write, read `status.rows[0]?.collection`
  and `status.rows[0]?.key`.

### Added

- A page can have your backend execute a command: `client.execute` shows the rows
  its `optimistic` callback writes, sends the command through `commandExecutor`,
  and confirms it on the stored rows. Declare it in `calque.config.json` as
  `{ "id": "close-issue", "kind": "backend" }`, start `calque serve` or
  `calque dev` with `--command-role`, the role your backend connects as, and run
  it with `executeCommand` from `@calque/grant/commands`. The commands a backend
  refuses carry their code in `MutationSubmissionError.rejectionCode`. See
  `docs/backend-commands.md`.
- `calque serve --change-readers` and `calque dev --change-readers` set how many
  PostgreSQL connections read changes for browsers further behind than the
  server keeps in memory, 8 by default. With 1, a source-wide server needs 23
  connections instead of 30, so it starts on a database plan with fewer, and a
  start refused for connections now says how many change readers would fit.
- An insert may leave a column to its PostgreSQL default. List the column under
  its command's `databaseDefaults` in `calque.config.json`, which `calque init`
  does for every column that has a default or an identity, and pass
  `databaseDefault(placeholder)` from `@calque/client` for it. The page shows the
  placeholder until the stored row arrives. `calque serve` refuses to start when
  a listed column has no default (`E_SERVE_COMMAND_COLUMN_WITHOUT_DEFAULT`). A
  primary-key column is always sent.
- A collection may be read-only: leave its command out of `calque.config.json`,
  or leave `commands` empty. Its bindings have no write methods and no grant can
  write its table. With no command at all, `calque serve` mounts no mutation
  route, opens no connection to write through and prints `mutations=none`.
  `calque init` writes a collection without a command for a table whose key it
  cannot write by, where it used to refuse.
- A table can be keyed by a unique index made its replica identity, as with
  `ALTER TABLE tasks REPLICA IDENTITY USING INDEX tasks_by_tenant_id`, and then
  needs no primary key. A tenant's table whose primary key is `id` alone is
  served one tenant at a time this way: `calque init --tenant-column` and
  `calque dev --tenant-column` print the statements that create such an index
  for a table whose key does not lead with the tenant column. Enrollment now
  refuses only `REPLICA IDENTITY NOTHING` (`REPLICA_IDENTITY_INSUFFICIENT`), and
  an index identity whose index is gone with `REPLICA_IDENTITY_INDEX_UNUSABLE`;
  `CUSTOM_REPLICA_IDENTITY_UNSUPPORTED` is no longer reported.
- `contains`, `startsWith` and `ilike` from `@calque/client` search a text
  column on the page, as PostgreSQL's `strpos`, `starts_with` and `ILIKE` do:
  `contains("title", search, { ignoreCase: true })` takes what a search box
  holds with nothing to escape. A NULL column matches neither the predicate nor
  its `not`. Lower case follows the Unicode simple lower case, which PostgreSQL
  gives under a libc UTF-8 collation and `pg_c_utf8`; under ICU collations a few
  letters differ, and under `C` every letter outside ASCII, as
  `docs/postgresql.md` lists.

### Changed

- Under steady writes, `calque serve` and `calque dev` no longer start a
  re-cut's brotli encode when the next re-cut is due before it would end and
  would cancel it, so the server stops spending CPU on encodes it then throws
  away. A skipped encode starts once writes slow enough for it to end first.
  The log says `brotli encode deferred` when one is skipped and
  `deferred brotli encode started` when it starts later.
- `calque dev --metrics-port` listens on `--bind-address`, as the HTTP listener
  does, so `calque dev` in a container whose ports the host publishes on its
  loopback address serves `/metrics` there too.
- Calque's acknowledgements to a source's replication slot no longer wait for a
  WAL flush of their own, so the source database flushes its WAL less often for
  each transaction Calque replicates.
- A page keeps each live change stream open for 30 s instead of 1 s, so it
  sends a change request about every 30 s instead of every second. A change
  that commits while the page reopens its stream, and so waits for the next
  one, happens about a thirtieth as often.
- Under a partitioned scope, a page whose bindings name fewer tables than its
  tenant's artifact holds now downloads only those tables from its tenant's
  second such page on, as a source-wide scope's pages already did. The first
  such page after each of the tenant's refreshes still downloads every table.

### Fixed

- Realtime changes no longer slow down while Calque's log grows in a database
  Calque has just been set up on. PostgreSQL kept the plans it made while the
  log was nearly empty, so each append, and after an early analyze each read
  that delivers changes, went through the whole log until autovacuum next
  analyzed it, often a minute or more later.
- A snapshot build no longer fails with `snapshot build status has an invalid or
  regressing timestamp` when the host's wall clock steps back, as NTP or a
  Docker VM's time sync can do while `calque dev` or `calque serve` prepares a
  table.
- A preparation no longer leaves `FATAL: connection to client lost` in the
  PostgreSQL log when it closes its temporary snapshot slot while PostgreSQL is
  still sending on it.
- `calque dev` and `calque serve` act on a SIGTERM at once while they move to the
  next schema generation with PostgreSQL not answering, instead of exiting up to
  19 s later with status 0. The 10 s stop bound starts at the signal, and a stop
  that could not release the retired generation's lease exits with status 1.
- `calque serve` and `calque dev` stop at once on SIGTERM while a page holds a
  change stream open, such as the catch-up a page runs after a fence, instead of
  waiting out the 10 s stop bound and exiting with status 1.
- A request with a body that `calque serve` or `calque dev` refuses while its
  source is not connected now gets the 503 answer. The connection used to be
  reset, which a reverse proxy such as Caddy reported as a 502.

## 0.5.0 (2026-11-29)

### Breaking

- `docker-compose.selfhost.yml` publishes PostgreSQL on 25452 and MinIO on 29001
  by default, instead of 55452 and 59001. Those sat in Linux's ephemeral port
  range, where `docker compose up` could fail with "address already in use". To
  keep the old ports, set `CALQUE_SELFHOST_POSTGRES_PORT=55452` and
  `CALQUE_SELFHOST_S3_PORT=59001`.

### Added

- `@calque/grant` signs both steps of a revocation: `mintFenceOrder` for
  `POST /v1/authorization/fence` and `signRevocationBarrier` for
  `POST /v1/authorization/barriers`. `calque-grant fence` and
  `calque-grant barriers` print the two request bodies from a shell.
- `inList(column, values)` matches the rows whose column equals any listed
  value, like PostgreSQL's `column = ANY(values)`. Use it instead of an `or` of
  `eq` calls: the list is held apart from the 64 KiB query specification, up to
  50,000 values and 4 MiB, so a query that filters by hundreds of ids no longer
  fails with `query specification exceeds 65536 bytes`, and it runs faster than
  the `or` of `eq` form. A NULL cell matches
  neither `inList` nor its `not`, and an empty list matches no row.
- `SyncError` has two new codes. `SCHEMA_SUSPENDED` (recovery `retry`) means the
  source's live schema no longer matches the server's configuration: the client
  waits it out like `ARTIFACT_PREPARING`, on the server's `Retry-After`, and
  reports it only when the wait would pass 120 s. `SCHEMA_MISMATCH` (recovery
  `none`) replaces `INVALID_RESPONSE` when the bootstrap plan does not bind the
  page's generated bindings, as when a served table or column the bindings name
  was renamed, dropped or retyped. Its message names the table and column; load a
  build generated from the current configuration. A served column the bindings do
  not name is still ignored. A `switch` over `SyncError["code"]` that ends in
  `satisfies never` needs a case for each.
- A schema change no longer needs `calque destroy`. Saving other columns or
  tables in `calque.config.json` under `calque dev`, starting `calque serve` with
  them, altering the publication, renaming a served enum value, or renaming,
  retyping or dropping a published column moves the source to its next schema
  generation: Calque prepares the working set again from a snapshot, and open
  pages rebuild on their own. When the live schema no longer has a table or
  column the configuration names, the source is suspended instead, answering
  `/readyz` and `/v1/bootstrap` with `503` and `SCHEMA_SUSPENDED`, until the
  schema or the configuration matches again; `calque serve` still refuses to
  start on such a schema. `docs/postgresql.md` describes each case.
- A release upgrades in place from the one before it: start the new image or
  binary on the same state directory and database, without `calque destroy`.
  Open pages keep their cursor and follow the upgraded server. `calque restore`
  and `calque verify-restore` read a recovery unit the release before took as
  well as this release's own.

  From this release on, a release started on state a later one wrote refuses
  it, says so, and names the remedy. Release 0.4.0 and earlier cannot tell, so
  roll back to one of them only after `calque destroy`.

### Changed

- A page's first catch-up sends each row its transactions change once per
  batch, as the batch's last transaction leaves it, instead of every
  transaction in turn, so a page opened under steady writes downloads and
  applies fewer changes. Change batches are now up to 16 MiB. `calque dev` and
  `calque serve` take `--no-compacted-catch-up` to send every transaction as
  before.
- When a statement on the control store or the canonical log fails, `calque`
  logs a warning with its SQLSTATE, or the connection's error when PostgreSQL
  sent none. Before, the warning only said the connection failed or returned
  an uncertain result.
- After the first page whose generated bindings name some of the served tables
  loads, `calque serve` prepares an artifact of only those tables at each new
  cut, and later pages that name the same tables download nothing of the
  others, under steady writes too. Right after a new cut, such a page
  downloads every served table until that cut's artifact of its tables is
  ready, and under steady writes that artifact is less compressed than on a
  quiet source. Under a `partitioned` scope, every page still downloads every
  served table of its tenant.
- A returning page reads the rows it stored four chunks ahead instead of one at
  a time, so it reaches `ready` sooner. In Chrome 157, on a fast link, an 81 MB
  stored copy now reads in a median of 70 ms instead of 118 ms, and a returning
  visit reaches `ready` before a cold load instead of after it.
- Results with text columns read faster: in Chromium, a page reads a
  21,000-row, 46-column result through `window()` in about a third of the time
  it took before, and every `run()` and `window()` that returns text gains with
  it.

### Fixed

- `calque serve` no longer restarts its replication session, answering every
  request `503` for a few seconds, when recording a change waits over a second
  on a row another transaction holds, as behind a commit PostgreSQL takes over
  a second to flush. It tries again for about 4 s first.
- A bootstrap is no longer answered `503 INTERNAL_RETRYABLE` when PostgreSQL
  takes over a second to flush the commit of a change `calque` is recording.
- A page that loads while `calque serve` re-establishes its replication session
  now waits for it, for up to about 10 s, instead of reporting `SERVER_ERROR`.
  The bootstrap answers `503 INTERNAL_RETRYABLE` during that window, which the
  client asks again for, and artifact downloads are served through it.
- When `calque serve` reconnects to its control database, it no longer waits
  on, and holds up, the bootstraps and recorded changes that read the
  canonical log's retention table. A reconnect behind one of them used to fail
  after a second.
- A page whose generated bindings name fewer tables than its server serves now
  loads, answers queries and follows changes to the tables it names, instead of
  failing with `SCHEMA_MISMATCH`. It ignores the other tables and their changes.
  A table the bindings name that the server does not serve is still refused.
- A browser write whose commit reaches Calque before PostgreSQL shows it to other
  sessions, which a loaded primary or a synchronous standby can cause, no longer
  stops `calque serve` or leaves the write pending on the page. Calque waits for
  the commit to turn visible, and after 2 seconds reconnects and waits again.
- A tenant whose rows keep moving to or from other tenants is no longer built
  again past its bound on moves while a page waits on it. The page is told the
  artifact is preparing, and the tenant is built when a page opens it again.
- Two Calque deployments can accept writes on one database. Each reads the
  other's write markers from the WAL, and used to take the first one for a
  corrupt record: it exited, and exited again at every restart until
  `calque destroy`.

## 0.4.0 (2026-11-17)

### Breaking

- A state directory prepared by 0.3.0, and a recovery unit 0.3.0 took, are
  refused and need `calque destroy`. Calque now records each served column's
  version, so `ALTER COLUMN ... TYPE` to the column's own type with a `USING`
  expression stops the server, asking for `calque destroy`, instead of leaving
  the old values served.
- `calque serve` and `calque dev` refuse to start when PostgreSQL could not
  hold their preparations. Each preparation holds a replication slot and a
  WAL sender beside change capture's, and the server needs 24 connections plus
  6 per preparation. A server that started under tighter
  `max_replication_slots`, `max_wal_senders`, `max_connections` or connection
  limits now refuses, naming the limit to raise.

### Added

- PostgreSQL 17 is supported as a source, beside 18.
- After a re-cut, a page that stored an older cut catches up from it instead
  of downloading the newest, while the server keeps that cut.
  `--recut-keep-ratio` (default 0.25) sets how many bytes of changes since an
  older cut the server keeps, per byte of the newest artifact; 0 keeps only
  the newest cut.
- `renderBootstrap` takes the page request's `Cookie` header as `cookie`, and
  leaves out the artifact preload when the page already holds that artifact.
- A page keeps its working set between visits, encrypted in the browser's
  origin private file system, and a returning page reads it from disk instead
  of downloading it again. `createSyncClient({ storeRows: false })` keeps
  nothing, `SyncClient.clearStoredRows()` erases what is kept, and
  `calque serve --no-stored-rows` or `calque dev --no-stored-rows` turns it
  off for every page.

### Changed

- A publication created for another set of tables is refused with the
  `DROP PUBLICATION` and `CREATE PUBLICATION` statements for its owner to
  run, instead of pointing at `calque destroy`, which keeps a publication
  another role owns.
- A returning page catches up sooner and with less memory: it asks for the
  changes since its stored copy while it reads that copy, and it decodes
  change frames with `@bufbuild/protobuf` 2.17.0.

### Fixed

- A table whose row-level security would filter Calque's reads is refused
  with `ROW_LEVEL_SECURITY_ACTIVE`, naming the role that needs `BYPASSRLS`,
  instead of serving an empty snapshot.
- `calque serve` and `calque dev` handle SIGINT and SIGTERM from the moment
  they print that they are ready, so a stop sent right then exits cleanly.
- A React Suspense retry that renders more than 5 seconds after a query
  settled takes back its rows instead of suspending and running the query
  again.

## 0.3.0 (2026-11-14)

### Breaking

- A state directory written by 0.2.0 needs `calque destroy`.

### Added

- `calque dev` reads `calque.config.json`, or the manifest `--config` names,
  and publishes only the columns each collection names, as `calque serve`
  does. Without a manifest, `--table` is still required and each table is
  served whole.

### Changed

- Adding a value to an enum no longer stops change capture. Renaming a
  value, swapping labels, re-adding an old label or renumbering still stops
  it and asks for `calque destroy`.
- The browser sorts an enum column in the order its type declares the
  labels.

## 0.2.0 (2026-11-14)

0.2.0 is tagged on the public repository but was never published to npm or
ghcr.io. Its changes reached them in 0.3.0.

### Breaking

- `sources[].connectionEnv` is now `sources[].databaseUrlEnv`, and
  `calque init --connection-env` is now `--database-url-env`. The old names
  are refused with the new one.
- `insert`, `update`, `delete` and `retryMutation` resolve only when the
  server accepts the write. A refused write rejects with
  `MutationSubmissionError`: `MUTATION_REJECTED`, or the new
  `MUTATION_CONFLICT` carrying the conflict the server named. After a lost
  response or a "try later" answer the client resends the write up to four
  times before it rejects with `MUTATION_AMBIGUOUS`.
- Every package requires Node `^22.23.4 || ^24.22.1 || >=26.12.1`.

### Added

- `@calque/grant` signs dataset grants and tenant orders from a Node
  backend, and `calque-grant keygen` creates the key. It needs no Rust
  toolchain.
- `calque serve` runs as a role that owns no table, and serves enums and
  domains. When the publication is missing it prints the
  `CREATE PUBLICATION` statement for the tables' owner.
- `calque serve` publishes only the columns each collection names, so a
  column a collection leaves out never leaves PostgreSQL.
- A page renews its plan before it expires and keeps its rows, instead of
  downloading its working set again.
- Amazon RDS's `rds_replication` role counts as the replication privilege.
- `calque inspect` and `calque destroy` accept the plaintext database URL
  `calque dev` accepts.

### Changed

- The client checks for the browser APIs it calls instead of the browser's
  brand.
- Refusals name the role, privilege, setting or variable to fix: a refused
  login, a missing privilege, a lost replication slot, a refused `Host` or
  `Origin`, an object-store setting, a missing manifest.
- A source whose publication was altered stops, even if the publication was
  put back before the next start.
- `inspect`, `serve` and `dev` warn when nothing bounds the WAL a stopped
  replication slot holds back.

### Fixed

- A restart after a crash no longer stops change capture with
  `ReplayBehindCompaction`.
- A recovery unit taken by 0.1.0 restores.
- A replication stream that stays silent past its bound is dropped and
  reconnected.
- Live-query resources no component subscribes to are released.

## 0.1.0 (2026-11-07)

The first public pre-alpha: `calque dev`, `calque serve` and the
`ghcr.io/calque-sh/calque` image, with `@calque/client`, `@calque/react`,
`@calque/core`, `@calque/protocol`, `@calque/worker` and `@calque/config`.
