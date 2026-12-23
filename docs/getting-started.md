# Getting started

This page takes an existing PostgreSQL 17 or 18 database and an existing Vite
app to a page that shows your own tables and follows a change made in `psql`. It runs
Calque's development server, `calque dev`, which serves one disposable
database on your machine without signed grants. [Production](#production)
says what changes for a deployment.

## What you need

- PostgreSQL 17 or 18 that you can reach as a superuser once, to create a role and a
  publication, and `psql` to run SQL. The examples use a database named `app`
  on `127.0.0.1:5432` with a superuser named `postgres`.
- A table to serve. Calque serves the columns its collection in
  `calque.config.json` names, and no other
  ([Publishing only some columns](postgresql.md#publishing-only-some-columns)).
  A table needs a primary key and supported column types
  ([What Calque needs from PostgreSQL](postgresql.md)).
- A Vite app, with Vite 8.1.4 or newer in the 8.x series, run in Chrome or another
  Chromium-based browser. React pages also need React 19 or newer.
- The `calque` binary, or Docker. [Install](../README.md#install) has both.

The examples use `public.tasks`. If you already have a table, adapt the table
and column names below and pick an unused ID for the insert in step 9.
To follow along with the sample data, run this SQL in `app` as your
application's table owner (`app_owner` in this guide).

```sql title="tasks.sql"
CREATE TABLE public.tasks (
  id bigint PRIMARY KEY,
  title text NOT NULL,
  done boolean NOT NULL DEFAULT false
);
INSERT INTO public.tasks VALUES (1, 'Open the page', false);
```

## 1. Check PostgreSQL

`calque` needs `wal_level=logical`, and two free replication slots and two
free WAL senders for each server it runs: one of each for change capture, and
one while it prepares the working set. Read what your server has:

```sh
export ADMIN_URL='postgresql://postgres:postgres@127.0.0.1:5432/app'
psql "$ADMIN_URL" -x -c "SELECT current_setting('server_version') AS version, current_setting('wal_level') AS wal_level, current_setting('max_replication_slots')::int - (SELECT count(*) FROM pg_replication_slots) AS free_slots, current_setting('max_wal_senders')::int - (SELECT count(*) FROM pg_stat_replication) AS free_wal_senders"
```

`wal_level` has to read `logical`, and both free counts at least 2. If not, set
them. A stock PostgreSQL starts with `wal_level=replica`:

```sh
psql "$ADMIN_URL" -c "ALTER SYSTEM SET wal_level = 'logical'"
```

`ALTER SYSTEM SET max_replication_slots = 20` and `ALTER SYSTEM SET
max_wal_senders = 20` raise the other two. None of the three takes effect
until PostgreSQL restarts: `brew services restart postgresql@18`,
`sudo systemctl restart postgresql`, or `docker restart <container>`, as you
run it. A managed database turns logical replication on in its console and
needs its direct endpoint, not a transaction pooler.

## 2. Create the role

Calque connects as a role that is not a superuser, has `REPLICATION`, can
`CREATE` in the database, and owns the tables it serves. As a superuser, in
your database:

```sh
psql "$ADMIN_URL" -v ON_ERROR_STOP=1 <<'SQL'
CREATE ROLE calque_sync LOGIN PASSWORD 'calque_sync' REPLICATION;
GRANT CREATE ON DATABASE app TO calque_sync;
GRANT CREATE, USAGE ON SCHEMA public TO calque_sync;
SQL
```

Use your own password. On Amazon RDS and Aurora, grant `rds_replication`
instead of writing `REPLICATION`.

The role has to own each table because the server runs
`CREATE PUBLICATION ... FOR TABLE`, which PostgreSQL allows only to a table's
owner. For an existing table, find its owner and make `calque_sync` a member
of that role, which leaves the table with its owner and your application's
migrations unchanged:

```sh
psql "$ADMIN_URL" -c "SELECT tablename, tableowner FROM pg_tables WHERE schemaname = 'public'"
psql "$ADMIN_URL" -c "GRANT app_owner TO calque_sync"
```

Here `tasks` belongs to `app_owner`; write your tables' owner. The other way is
`ALTER TABLE tasks OWNER TO calque_sync`, which hands the table over: its
former owner then has to be a member of `calque_sync` to alter it.

On Supabase, `postgres` owns the tables and is not a superuser, so it cannot
make `calque_sync` a member of itself, and it may not run `ALTER SYSTEM`,
which step 1 does not need there: `wal_level` is already `logical`. Grant the
rows instead, `GRANT SELECT, INSERT, UPDATE, DELETE ON public.tasks TO
calque_sync`, through `$ADMIN_URL`, and create step 3's publication through
`$ADMIN_URL` too. `calque dev` then stops once with the `CREATE PUBLICATION`
statement for its own publication: run it the same way, then start `calque
dev` again.

## 3. Publish the tables

`calque inspect` reads the tables through a PostgreSQL publication that you
create. Calque connects through `CALQUE_DATABASE_URL`, which every command here
reads. Create the publication as `calque_sync`:

```sh
export CALQUE_DATABASE_URL='postgresql://calque_sync:calque_sync@127.0.0.1:5432/app'
psql "$CALQUE_DATABASE_URL" -c "CREATE PUBLICATION calque_app FOR TABLE public.tasks"
```

Name every table you want on the page after `FOR TABLE`, separated by commas.
Write `127.0.0.1` for a database on this machine: any host name, `localhost`
included, needs TLS that verifies the server
([the database URL](postgresql.md#the-database-url)).

A collection takes its table's name, which has to match
`^[a-z][a-z0-9]*(?:[._-][a-z0-9]+)*$`: lowercase ASCII letters and digits,
starting with a letter, with a single `.`, `_` or `-` between them. `tasks` and
`issue_notes` pass. `User`, `2fa` and `order__items` do not, and `calque init`
refuses them in step 4. Rename such a table, or enroll a projection table
instead: a plain table with a name that passes, holding only the columns a
page may read, which your application or a trigger keeps in step with the
original.

```sql
ALTER TABLE "User" RENAME TO users;
```

## 4. Describe the tables

Run these commands from your application's root. If you use Docker, follow
the [container recipes for `inspect` and `init`](cli.md#running-in-a-container).
`calque inspect` checks that every table can be served and prints its schema.
`calque init` turns that schema into `calque.config.json`, one collection per
table.

```sh
calque inspect --source primary --publication calque_app --table public.tasks > calque.inspection.json
calque init --from-inspection calque.inspection.json --application-id my-app
```

`inspect` names the table, column and reason for every refusal, with a code
that [the refusal table](postgresql.md#when-calque-refuses-a-table-or-a-setting)
explains. After you change the tables, run both commands again, with
`calque init --force`.

Each collection names every column of its table. To keep one off the page,
such as a password hash, delete it from the collection's `columns` and from
its command's `writableColumns`: `calque dev` and `calque serve` then publish
the table without it, and PostgreSQL never sends it.

## 5. Install the packages

```sh
npm install @calque/client
npm install -D @calque/config
```

`@calque/client` is the browser client and brings the Vite plugin.
`@calque/config` renders the typed schema from `calque.config.json`.
`@calque/client` needs Vite 8.1.4 or newer in the 8.x series. React pages also install
`@calque/react`, which needs React 19 or newer.

## 6. Add the plugin and the client

Add `calque()` to `vite.config.ts`. Serve the page on `127.0.0.1:5173`, the
origin `calque dev` allows by default; `strictPort` makes Vite fail instead of
moving to another port, which `calque dev` would refuse:

```ts title="vite.config.ts"
// vite.config.ts
import { calque } from "@calque/client/vite";
import { defineConfig } from "vite";

export default defineConfig({
  plugins: [calque()],
  server: { host: "127.0.0.1", port: 5173, strictPort: true },
});
```

Under `vite`, the plugin renders `calque.config.json` into
`calque.generated.ts` and `calque.start.generated.ts` when Vite starts and
whenever the file changes, and before `vite build`. It also proxies `/_calque/`
to `calque dev`, so the page never holds the development bearer. Without Vite,
`npx calque-bindings` renders the same files.

Give the page somewhere to draw, in `index.html`, and create the client in
`main.ts`:

```html title="index.html"
<!doctype html>
<html lang="en">
  <body>
    <p id="status" role="status">Connecting…</p>
    <ul id="tasks"></ul>
    <script type="module" src="/main.ts"></script>
  </body>
</html>
```

```ts title="main.ts"
// main.ts
import { createSyncClient } from "@calque/client";
import { renderedConnection } from "@calque/client/bootstrap-start";
import { schema } from "./calque.generated.js";

const { endpoint, bearerToken } = renderedConnection();
const client = createSyncClient({
  endpoint,
  auth: () => ({ bearerToken }),
  schema,
});

const tasks = client.db.tasks.query().orderBy("id").subscribeWindow(0, 100);
const status = document.getElementById("status")!;
const list = document.getElementById("tasks")!;

function render() {
  const sync = client.status;
  const snapshot = tasks.getSnapshot();
  if (sync.state === "error" || sync.state === "locked") {
    list.replaceChildren();
    status.textContent = `${sync.state}: ${sync.error.code} — ${sync.error.message}`;
    return;
  }
  if (snapshot.status !== "ready") {
    list.replaceChildren();
    status.textContent =
      snapshot.status === "error"
        ? `error: ${snapshot.error.code} — ${snapshot.error.message}`
        : "Loading tasks…";
    return;
  }
  const { rows, total } = snapshot.result;
  status.textContent =
    total === 0 ? "No tasks" : `Showing ${rows.length} of ${total}`;
  list.replaceChildren(
    ...rows.map((task) => {
      const item = document.createElement("li");
      item.textContent = `${task.done ? "done" : "open"}: ${task.title}`;
      return item;
    }),
  );
}

client.subscribe(render);
tasks.subscribe(render);
render();
```

`subscribeWindow(0, 100)` keeps the first 100 rows in ID order and the total
count current. The browser has the whole collection, so changing the window
doesn't request another page from PostgreSQL.

`client.db.tasks` is typed from the `tasks` table. A key that is an `int8` is a
`bigint`, so a row's key is `1n`, not `1`. The
[client's README](../client/packages/client/README.md) has the query rules.
`@calque/react` puts the client in a `SyncProvider` and reads with
`useLiveQuery`; [its README](../client/packages/react/README.md) shows a
component.

## 7. Run `calque dev`

`calque dev` enrolls the database, creates its own publication, replication
slot and `calque_control` schema in it, serves it on `127.0.0.1:8787`, and
writes its address and bearer to `.calque-dev/client.env`. It serves the tables
and columns `calque.config.json` names. Run it from your application's root,
where step 4 wrote that file, and where the Vite plugin reads the nearest
`.calque-dev` at or above the page's root. It reads `CALQUE_DATABASE_URL`, so
export the variable from step 3 in this terminal as well.

### With the calque binary

```sh
calque dev --public-base-url http://127.0.0.1:5173/_calque/ \
  --acknowledge-disposable-source
```

`--public-base-url` is the Vite proxy's address, which every URL the server
hands the page names. When you save an edit to the columns in
`calque.config.json`, the running server prepares the tables again with the
columns the file names, within seconds, and the open page rebuilds from them.
The server keeps running; leave it in this terminal. `calque dev` allows the origin
`http://127.0.0.1:5173` unless `--allow-origin` names another.

### With the container

The image runs the same `calque`. It reads the URL from the environment, writes
`.calque-dev` into the directory you mount, and has to run as your user so that
directory stays yours. On Linux the container shares the host's network, so
`127.0.0.1` is your machine:

```sh
export CALQUE_DATABASE_URL='postgresql://calque_sync:calque_sync@127.0.0.1:5432/app'
docker run --rm -e CALQUE_DATABASE_URL --network host \
  -v "$PWD":/work -w /work --user "$(id -u):$(id -g)" \
  ghcr.io/calque-sh/calque dev \
  --public-base-url http://127.0.0.1:5173/_calque/ \
  --acknowledge-disposable-source
```

On Docker Desktop the container has a network of its own, so `127.0.0.1` is the
container, and the host answers as `host.docker.internal`. Calque refuses a
host name without verified TLS, except that `calque dev`, `inspect` and
`destroy` accept an explicit `sslmode=disable` and print a warning naming the
host: the password and every row cross to your machine in plaintext, so use it
only for a disposable database. The container also has to bind `0.0.0.0` and publish its port on your
loopback address:

```sh
export CALQUE_DATABASE_URL='postgresql://calque_sync:calque_sync@host.docker.internal:5432/app?sslmode=disable'
docker run --rm -e CALQUE_DATABASE_URL -p 127.0.0.1:8787:8787 \
  -v "$PWD":/work -w /work --user "$(id -u):$(id -g)" \
  ghcr.io/calque-sh/calque dev --bind-address 0.0.0.0 \
  --public-base-url http://127.0.0.1:5173/_calque/ \
  --acknowledge-disposable-source
```

PostgreSQL has to listen on an address the container can reach and allow it in
`pg_hba.conf`.

## 8. Open the page

In a second terminal, from the application's root:

```sh
npx vite
```

Open `http://127.0.0.1:5173`. With the sample data the page shows
`open: Open the page`. An empty table shows `No tasks`. If the page stays
on `Connecting…`, check the browser console and the terminal running Vite.
If the page reports an error, check the terminal running `calque dev` for
the same code.

## 9. Change a row

In a third terminal, export `CALQUE_DATABASE_URL` from step 3 again. Use
`127.0.0.1` for `psql` on your machine even if the Docker Desktop container
uses `host.docker.internal`. Commit a change while the page is open.

```sh
psql "$CALQUE_DATABASE_URL" -c "INSERT INTO tasks VALUES (2, 'Watch it arrive', false)"
```

The sample row appears without a reload. With your own data, a row outside
the first 100 changes the count. To update the sample task from the page,
call `client.db.tasks.update({ id: 1n }, { done: true })`. The page shows
the change immediately, before PostgreSQL confirms it.

To remove what `calque dev` created, stop it and run
`calque destroy --state-dir .calque-dev --yes`, which drops its publication
and replication slot. It reads `CALQUE_DATABASE_URL` too.

## Production

`calque dev` is for a disposable database on your machine. `calque serve`
replaces it: it verifies short-lived grants that your backend signs with an
Ed25519 key, serves a database over TLS that verifies its name, and runs
behind HTTPS. It reads the publication its configuration names, so its role
needs to own no table: the tables' owner creates the publication and grants
the role the rows ([The role](postgresql.md#the-role)).

Serve it the way the plugin does in development: under `/_calque/` on your
application's own origin. Your edge forwards that path to `calque serve` with
the prefix stripped, and the page's `endpoint` stays `"/_calque/"`. On one
origin the browser fetches the working set over the connection that brought
the page, and sends no CORS preflight.
[TLS at the edge](design/operations.md#tls-at-the-edge) lists what the edge
has to do. [Self-hosting](self-host.md) walks it from a clean checkout, and
[operations](design/operations.md) lists every setting.
