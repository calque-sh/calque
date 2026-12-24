# What Calque needs from PostgreSQL

PostgreSQL must be version 17 or 18 with logical WAL, free replication-slot and
WAL-sender capacity, and UTF-8. Calque opens every connection with
`TimeZone=UTC`, `DateStyle=ISO,MDY`, `bytea_output=hex` and
`extra_float_digits=1`, so a role's or database's own defaults for them do not
matter. The connecting role must be a **non-superuser** with `REPLICATION`: enrollment
rejects a superuser with `SUPERUSER_NOT_LEAST_PRIVILEGE`, so the bootstrap role
a stock `postgres` image creates cannot be used. That role also needs `CREATE`
on the database, for Calque's own `calque_control`, `calque_internal` and
`calque_commands` schemas, and `SELECT` on the enrolled tables, with `INSERT`, `UPDATE` and
`DELETE` when pages write through Calque. Under `calque serve` it needs to own
nothing.

Enrolled tables must be permanent, non-partitioned ordinary tables with
supported columns and a key. Calque identifies each row by its key: the
primary key under the default replica identity, which PostgreSQL takes from
the primary key, and under `REPLICA IDENTITY FULL`, which is accepted but
makes PostgreSQL write the whole old row to the WAL on every update and
delete. Under `REPLICA IDENTITY USING INDEX` the key is that index's key
columns, in the index's order, and the table needs no primary key (see
[Keying a table by an index](#keying-a-table-by-an-index)). `NOTHING` is
refused.

A supported column has one of these `pg_catalog` types: `bool`, `int2`,
`int4`, `int8`, `float4`, `float8`, `numeric`, `text`, `varchar`, `bpchar`,
`bytea`, `uuid`, `json`, `jsonb`, `date`, `time`, `timestamp` or
`timestamptz`. An enum travels as its label's text and a domain as the type
under it, through any chain of domains, so either is supported when that type
is. A write still goes through the column's own type, so PostgreSQL checks the
label or the domain's constraints. The browser orders an enum column as
PostgreSQL does, in the order its type declares the labels, so every browser
receives every label of the type, whatever rows its grant reaches. Calque
serves an enum of at most 4,096 labels: it refuses to start on a larger one
and stops when one grows past that. A page that
loaded before a value was added orders that value after the labels it knows
until it loads again. Any other type, an array, range, composite
or extension type among them, is refused with `TYPE_CODEC_UNSUPPORTED`, and a
generated column with `GENERATED_COLUMN_UNSUPPORTED`. A key column
must be `bool`, `int2`, `int4`, `int8`, `text`, `varchar`, `uuid` or `bytea`,
or an enum or domain carried as one of them
(`PRIMARY_KEY_CODEC_UNSUPPORTED`), and a `text` or `varchar` key needs a
deterministic collation (`PRIMARY_KEY_COLLATION_NONDETERMINISTIC`). A tenant
column must be a built-in `int2`, `int4`, `int8`, `uuid`, `text` or `varchar`. `calque inspect`
checks every published column of each table and fails with these codes before
anything is enrolled.

Renaming a value of an enum that an enrolled column uses changes the text of
every row holding it, and PostgreSQL logs no row change for it. Calque records
which value holds each label it serves and reads those enums every second
while it streams and at every start. Adding a value, with or without `BEFORE`
or `AFTER`, keeps it serving. Renaming a value it enrolled or has served, or
giving that value's label to another, moves the source to its next schema
generation, which prepares the working set again from a snapshot (see
[Schema changes](#schema-changes)). Two cases move it with nothing served
wrong: PostgreSQL renumbering
an enum after many values were added before one another, and a row taking a
new value while another value of the same enum changed and Calque read
neither change before the row, as with two values added while Calque was
stopped, or within the second before a row takes one while it streams.
Adding values while Calque runs, a few seconds before a row takes one,
avoids the second case.

Dropping or renaming a published column, or changing its type or type
modifier, changes it for every row with no row change logged either. Calque
reads the definition of every published column every second while it streams
and at every start, and stops change capture the same way.

`ALTER COLUMN ... TYPE` to the column's own type and modifier with a `USING`
expression changes every value and leaves the definition as it was. It does
give the column's catalog row and the table's storage file new versions in one
transaction, and Calque reads both with the definition: when both changed
since its last read, it stops change capture the same way. A change to the
column alone, such as a grant, a default or `NOT NULL`, keeps it serving, and
so does a new file alone, from `VACUUM FULL`, `CLUSTER` or `TRUNCATE`. Both
between two of Calque's reads stop it too: within the same second while it
streams, or both while it is stopped.

Change capture gives up a replication stream that carries nothing for its
walsender's `wal_sender_timeout`, at least 5 s and 60 s when it is 0, and
reconnects. A healthy walsender sends a keepalive within half that time.

## The role

Create the role in the application's database, as a superuser or as a role
that owns the database and has `CREATEROLE` and `REPLICATION`. Use your own
password:

```sql
CREATE ROLE calque_sync LOGIN PASSWORD 'calque_sync' REPLICATION;
GRANT CREATE ON DATABASE app TO calque_sync;
```

On Amazon RDS and Aurora, `GRANT rds_replication TO calque_sync` replaces the
`REPLICATION` attribute.

The tables' owner creates the publication `calque serve` reads, naming every
table to serve, and grants Calque's role the rows:

```sql
CREATE PUBLICATION calque_app FOR TABLE public.projects, public.tasks;
GRANT SELECT, INSERT, UPDATE, DELETE ON public.projects, public.tasks TO calque_sync;
```

A table under row-level security needs Calque's role to read past its
policies. Otherwise PostgreSQL hands the snapshot only the rows the policies
allow while change capture sends every row, so Calque refuses the table with
`ROW_LEVEL_SECURITY_ACTIVE`. A superuser, or a role that has `BYPASSRLS`,
grants it:

```sql
ALTER ROLE calque_sync BYPASSRLS;
```

What each browser receives is decided by Calque's own authorization, not by
the table's policies. A table in a schema other than `public` also needs
`GRANT USAGE ON SCHEMA <schema> TO calque_sync`. When the publication is
missing, Calque creates it only if its role owns every table, and otherwise
refuses with that `CREATE PUBLICATION` statement for the owner to run.
`calque destroy` drops the publication only when Calque's role owns it, and
says so when it keeps one.

`calque dev` names its own publication and creates it when its role owns the
tables it serves. When it does not, it refuses with the `CREATE PUBLICATION`
statement for the tables' owner to run once, then serves from that
publication, and `calque destroy` keeps it. A table that `calque_sync` creates
itself is its own; creating one in `public` needs this grant, from the
database's owner or a superuser:

```sql
GRANT CREATE, USAGE ON SCHEMA public TO calque_sync;
```

For a table that exists, the owner runs that statement, or `calque_sync`
becomes a member of the owner's role so that `calque dev` creates the
publication itself. The grant comes from a superuser or from a role holding
`ADMIN OPTION` on the owner's role, as the role that created it does. Either
way the table stays with its owner and your migrations are unchanged:

```sql
SELECT tablename, tableowner FROM pg_tables WHERE schemaname = 'public';
GRANT app_owner TO calque_sync;
```

## Publishing only some columns

A column a collection leaves out of its `columns` in `calque.config.json`
stays inside PostgreSQL. `calque serve`, and `calque dev` when it reads the
file, create their publication with a column list naming each collection's
columns, so pgoutput never sends the others, and no artifact, change, plan or
command carries them, for any grant. To keep
a password hash or an internal note out, delete the column from the
collection's `columns` and from its command's `writableColumns`. When
Calque's role does not own the tables, `serve` prints the statement for their
owner to run, lists included:

```sql
CREATE PUBLICATION calque_app FOR TABLE public.users (id, name, team_id);
```

A publication that already exists must publish exactly each collection's
columns, through a list or as the whole table. When Calque's role owns it, a
start whose collections name other columns alters it to publish them and moves
the source to its next schema generation. When another role owns it, `serve`
refuses and prints the statement that publishes the right ones, and the start
after its owner runs it moves the source. `calque dev` reads
`calque.config.json` again every second and moves the source when its
collections change, without a restart.

The columns must include the key: `serve` and `dev` refuse a
collection that leaves out a key column before they create the publication,
and enrollment refuses a list without one
(`PUBLICATION_COLUMN_LIST_OMITS_KEY`). PostgreSQL refuses every update and
delete on a table with `REPLICA IDENTITY FULL` while a publication lists its
columns, even all of them, so Calque refuses a list on such a table
(`PUBLICATION_COLUMN_LIST_WITH_FULL_IDENTITY`) and `serve` publishes it whole:
its collection names every column, or the table goes back to `REPLICA
IDENTITY DEFAULT`.

A column outside the list may have any type, generated columns included, and
a migration may add, change or drop it while Calque runs. PostgreSQL refuses
to drop a column a publication lists: remove it from `columns` and
`writableColumns`, restart `serve`, which moves the source to a generation
without it, then drop it. When a
column outside the list is `NOT NULL` with no default, an insert through
Calque cannot give it a value, so the table takes updates and deletes but no
insert: `calque init` offers none, and `serve` refuses a command that lists
`insert` (`E_SERVE_COMMAND_OPERATION_UNADMITTED`). On every table, a write
PostgreSQL refuses names the broken constraint to the browser only when the
constraint is the table's own and reads served columns alone, a foreign key's
referenced columns included, as the catalog held it when Calque started. Any
other refusal reaches the browser as an unnamed conflict. A row filter is still
refused with `PUBLICATION_ROW_FILTER_UNSUPPORTED`, because Calque serves
complete tables. Changing the publication while Calque runs moves the source
to its next schema generation, and the move puts back the definition the
collections name when Calque's role owns the publication. Run with `--table` and no
`calque.config.json`, `calque dev` creates its publication without a list, so
every column of each table reaches the browser.

## Keying a table by an index

A tenant's table leads its key with the tenant column. A table keyed by `id`
alone, with a `tenant_id` column beside it, keeps its primary key and is keyed
by a unique index on both instead:

```sql
CREATE UNIQUE INDEX CONCURRENTLY tasks_by_tenant_id ON public.tasks (tenant_id, id);
ALTER TABLE public.tasks REPLICA IDENTITY USING INDEX tasks_by_tenant_id;
```

`calque init --tenant-column` and `calque dev --tenant-column` print these
statements for a table whose key does not lead with the column, preceded by
`ALTER TABLE ... ALTER COLUMN tenant_id SET NOT NULL` when the column allows
null. The collection's `primaryKey` then names the index's key columns,
`["tenant_id", "id"]`, as `calque init` writes it. Building the index does
not block writes; changing the replica identity takes a brief
`ACCESS EXCLUSIVE` lock and moves the source to its next schema generation. A
tenant's build reads its rows through the index.

PostgreSQL logs the index's columns, not the primary key's, as the old key of
an update or a delete, and only for a delete or an update that changes one of
them. The publication's column list must hold them, and PostgreSQL refuses
updates and deletes when it does not. The primary key still holds in
PostgreSQL: an insert under an `id` another tenant's row has fails on it, and
an `INSERT ... ON CONFLICT (id) DO UPDATE` that names another tenant updates
the existing row, which stays with its own tenant.

Dropping the index leaves the table with no replica identity, and PostgreSQL
then refuses its updates and deletes while it is published. Calque stops
delivery at the table's next change, refuses the table with
`REPLICA_IDENTITY_INDEX_UNUSABLE` until a valid unique index is its replica
identity again, and then serves it under the next schema generation.

## Child tables

A comment belongs to a task, and the task names its project. Under
`--tenant-column project_id`, the comments need a `project_id` of their own:
Calque decides who reads a row from that row alone. `calque init` and
`calque dev` read the foreign keys, refuse a table that would be shared while
it references a tenant's table, however many references away the tenant is, and
print these statements for it:

```sql
ALTER TABLE public.comment ADD COLUMN project_id int8;
CREATE FUNCTION public.comment_fill_project_id() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.task_id IS NOT NULL THEN
    SELECT parent.project_id INTO NEW.project_id FROM public.task AS parent WHERE parent.id = NEW.task_id;
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER comment_fill_project_id BEFORE INSERT OR UPDATE OF task_id ON public.comment
  FOR EACH ROW EXECUTE FUNCTION public.comment_fill_project_id();
ALTER TABLE public.comment ADD CONSTRAINT comment_project_id_fkey
  FOREIGN KEY (project_id, task_id) REFERENCES public.task (project_id, id)
  ON UPDATE CASCADE ON DELETE CASCADE NOT VALID;
UPDATE public.comment AS child SET project_id = parent.project_id
  FROM public.task AS parent WHERE parent.id = child.task_id AND child.project_id IS NULL;
ALTER TABLE public.comment VALIDATE CONSTRAINT comment_project_id_fkey;
```

The statements that key the table by `(project_id, id)` follow. The application
keeps writing comments as before: the trigger fills `project_id`. The foreign
key on both columns keeps it right afterwards. When a task moves to another
project, PostgreSQL moves its comments in the same transaction, and it refuses
a comment whose project is not its task's. A comment inserted while its task
moves can fail on that key; retry it, as after any serialization failure.

The `UPDATE` rewrites every row of the table in one transaction and locks them
until it commits. On a large table that is being written, run it in batches of
keys. A publication with a column list for the table has to name the new column
too.

A row that references two tenants' rows, such as a link between tasks of two
projects, is read by one of the tenants alone, and the statements say which
reference gives it. [Rows of two tenants](#rows-of-two-tenants) gives it to
both. A table that references a tenant's table and holds nothing private takes
`--shared-table public.badge` instead, and every tenant reads it whole.

## Rows of two tenants

A link between two tasks belongs to both of their projects. Serve a second
table that holds one row per end of the link, each in its own task's project,
and leave the first one out of the publication:

```sql
CREATE TABLE public.task_link_end (
  project_id int8 NOT NULL,
  link_id int8 NOT NULL REFERENCES public.task_link(id) ON DELETE CASCADE,
  task_is text NOT NULL CHECK (task_is IN ('source', 'target')),
  task_id int8 NOT NULL,
  other_task_id int8 NOT NULL,
  PRIMARY KEY (project_id, link_id, task_is),
  UNIQUE (link_id, task_is),
  FOREIGN KEY (project_id, task_id) REFERENCES public.task (project_id, id)
    ON UPDATE CASCADE ON DELETE CASCADE
);
CREATE INDEX ON public.task_link_end (project_id, task_id);

CREATE FUNCTION public.fill_task_link_ends() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'UPDATE' THEN
    DELETE FROM public.task_link_end WHERE link_id = OLD.id;
  END IF;
  INSERT INTO public.task_link_end
  SELECT task.project_id, NEW.id, link_end.task_is, task.id, link_end.other_task_id
  FROM (VALUES ('source', NEW.source_task_id, NEW.target_task_id),
               ('target', NEW.target_task_id, NEW.source_task_id))
         AS link_end(task_is, task_id, other_task_id)
  JOIN public.task ON task.id = link_end.task_id
  FOR KEY SHARE OF task;
  RETURN NULL;
END $$;
CREATE TRIGGER fill_task_link_ends AFTER INSERT OR UPDATE ON public.task_link
  FOR EACH ROW EXECUTE FUNCTION public.fill_task_link_ends();

UPDATE public.task_link SET id = id;
```

The foreign key on both columns needs a unique index on `task (project_id, id)`.
It moves an end when its task changes project, and the other end stays where it
is. The role that writes links needs `INSERT` and `DELETE` on
`task_link_end`, and `SELECT` and `UPDATE` on `task`, which `FOR KEY SHARE`
asks for. The last statement fills the table from the links that exist.

A page reads a task's links from the ends whose `task_id` is that task. It
receives the id of a task it may not read when only one end is in its project,
so an end holds nothing else about the other task.
## Rows that change tenant

A row whose tenant column changes leaves the pages of one tenant and enters
those of the other, as a delete and an insert, and nothing is downloaded
again. The insert needs every value of the row, and PostgreSQL leaves one out
of its log when it is long enough to be stored out of line, about 2 KB, and
the update did not write it. The pages the row enters then load their rows
again. When such rows change tenant often, have a trigger write the long
column back, which puts it in the log. The same goes for a child table that
moves with its parent, whose cascaded update writes the tenant column alone:

```sql
CREATE FUNCTION public.log_moved_task() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  NEW.description := NEW.description || '';
  RETURN NEW;
END $$;

CREATE TRIGGER log_moved_task BEFORE UPDATE OF tenant_id ON public.tasks
FOR EACH ROW WHEN (OLD.tenant_id IS DISTINCT FROM NEW.tenant_id)
EXECUTE FUNCTION public.log_moved_task();
```

`BEFORE UPDATE OF tenant_id` fires only for an update that names the column.
Where another trigger sets it, declare the trigger `BEFORE UPDATE` and give it
a name that sorts after the other's.

## Schema changes

The tables and columns a source serves are its schema generation. A change to
them moves the source to the next generation, with no `calque destroy`:
Calque stops appending to its change log, prepares the working set again from
a snapshot, and serves it under the new generation. Every change committed
during the move is in that snapshot. Open pages rebuild on their own, and a
page that loads during the move waits for it. These move a source:

- a start of `serve`, or a save of `calque.config.json` under `dev`, whose
  collections name other tables or columns;
- a published column renamed, retyped, dropped or rewritten in place, whether
  Calque was streaming or stopped;
- a value of a served enum renamed;
- the publication altered.

A move costs one snapshot and one rebuild of every open page. For a column
rewritten in place on a table published whole, an enum value renamed, a table
dropped or a publication altered behind Calque's back, a page can show old
values beside newer commits for up to about a second before the move replaces
them; the other changes show nothing wrong.

When the live schema no longer has what the collections name, such as a served
column renamed or dropped, Calque suspends the source instead. It logs the
table, the column and the edit to `calque.config.json` that binds them,
answers `/readyz` with `503` and every bootstrap with `503` and
`SCHEMA_SUSPENDED`, and tries again every second. It serves again once the
schema or the configuration binds. A running `serve` suspends, but a start of
`serve` refuses such a schema, since its configuration is the one thing a
start can change. While a source is suspended its slot keeps WAL, as it does
while Calque is stopped.

PostgreSQL refuses to retype or drop a column a publication lists. There are
two ways through: leave the column out of the collection's `columns` and
`writableColumns`, migrate, then name it again, each step a move; or add a new
column, backfill it, and switch the collection to it.

A page built from an older `calque.config.json` keeps working when a column is
added. A page whose generated bindings name a table or column the new
generation does not serve fails with `SCHEMA_MISMATCH`, and only a build
generated from the new configuration loads. A table the new generation serves
and the page's bindings do not name does not fail the page, though the move
rebuilds it like any open page. To remove a column, ship the
application built without it first, then the configuration.

## Protecting the primary's disk

A replication slot keeps every WAL segment written since Calque last confirmed
a position. A running Calque confirms continually, but while it is stopped the
slot holds WAL back until the primary's disk fills. PostgreSQL 18 bounds that
two ways; set at least one, in `postgresql.conf` or with `ALTER SYSTEM`, and
reload. PostgreSQL 17 has only the first:

```
max_slot_wal_keep_size = 10GB        # give up a slot that holds back more WAL than this
idle_replication_slot_timeout = 1d   # give up a slot unused for this long
```

`calque serve`, `calque dev` and `calque inspect` warn when none is set.
Once PostgreSQL gives up the slot, the WAL Calque needs to resume is gone:
Calque stops and names the cause, and `calque destroy`, then a new start,
prepares the working set again from a snapshot. Choose the bound by the
longest outage you want Calque to resume from rather than rebuild.

## The database URL

A database on this machine is reached in plaintext, through a numeric loopback
address such as `127.0.0.1` or a Unix socket directory:

```sh
export CALQUE_DATABASE_URL='postgresql://calque_sync:secret@127.0.0.1:5432/app'
export CALQUE_DATABASE_URL='postgresql:///app?host=%2Fvar%2Frun%2Fpostgresql&user=calque_sync&password=secret'
```

Any other host, `localhost` included, is reached only over TLS that verifies
the server's certificate and name. Add `sslmode=verify-full` and
`sslrootcert`, the absolute path of a PEM file of the CA certificates to trust:

```sh
export CALQUE_DATABASE_URL='postgresql://calque_sync:secret@db.example.com/app?sslmode=verify-full&sslrootcert=/etc/ssl/certs/ca-certificates.crt'
```

A server whose certificate comes from a public CA verifies against the
system's bundle: `/etc/ssl/certs/ca-certificates.crt` on Debian, on Ubuntu and
in Calque's container image, `/etc/ssl/cert.pem` on macOS. A provider that
signs with its own CA publishes that CA as a file to download. Calque refuses
`sslmode=require`, `verify-ca` and `prefer`, because none of them checks the
server's name, and it does not present client certificates.

A managed PostgreSQL has to meet the requirements above. Turn on its logical
replication setting, and use its direct endpoint: a connection pooler in
transaction mode cannot carry the replication connection. Amazon RDS and Aurora
grant replication through membership in `rds_replication` rather than the
`REPLICATION` attribute, and Calque accepts either. Calque has not yet been run
against a managed provider.

The guard rejects service and service-file URL parameters, alternate libpq
routing parameters, a list of hosts, and routing variables such as
`PGSERVICE`, `PGHOST`, and `PGPORT`, then supplies the port, transport profile,
and finite connection timeout itself, so every connection it opens goes to
that one endpoint. Docker may forward a loopback endpoint to a container
address, so `inet_server_addr()` is deliberately not required to be loopback;
treat any local TCP forwarder and the PostgreSQL instance behind it as part of
the trusted environment.

## Case in text predicates

`contains` and `startsWith` with `ignoreCase`, and `ilike`, lower each
character to its Unicode simple lower case in the browser. PostgreSQL lowers
by the column's collation, so the page and the database select the same rows
under some collations and not under others. On PostgreSQL 17.12 and 18.7:

| Collation | Where the page and PostgreSQL differ |
| --- | --- |
| libc UTF-8, such as `en_US.utf8`, and builtin `pg_c_utf8` | Nowhere among the values tested. |
| ICU, such as `und-x-icu`, and builtin `pg_unicode_fast` (18) | `İ`, which PostgreSQL lowers to `i̇` and the page to `i`, and a final `Σ`, which PostgreSQL lowers to `ς` and the page, like any `Σ`, to `σ`. |
| `C` and `POSIX` | Every letter outside ASCII: PostgreSQL lowers only `A` to `Z`. |

ICU was tried with its root locale, `und-x-icu`. A locale with its own case
rules, such as Turkish or Lithuanian, differs on more letters. The page lowers
by the browser's Unicode tables, so a character one of the two sides does not
know yet can lower differently. Calque refuses no collation for this: a text
predicate over any text column works, with the differences above.

`_` matches one character, as it does in a UTF-8 database, whatever the number
of bytes the character takes.

## When Calque refuses a table or a setting

`calque inspect` lists every refusal at once, each with a code, and `calque
dev` and `calque serve` refuse to start on the same ones. Fix them in
PostgreSQL, as a superuser or the table's owner, and run the command again.
Names in the fixes stand for yours: `tasks` is a table, `calque_app` the
publication, `calque_sync` the role.

| Code | Cause | Fix |
| --- | --- | --- |
| `POSTGRES_VERSION_UNSUPPORTED` | The server is not PostgreSQL 17 or 18. | Upgrade to 18. |
| `SERVER_ENCODING_UNSUPPORTED` | The database is not UTF-8. | A database's encoding cannot change: create one with `CREATE DATABASE app ENCODING 'UTF8' TEMPLATE template0` and move the tables. |
| `WAL_LEVEL_NOT_LOGICAL` | `wal_level` is `replica`, which is what a stock server starts with. | `ALTER SYSTEM SET wal_level = 'logical'`, then restart PostgreSQL. On a managed database, turn on logical replication in its console. |
| `NO_REPLICATION_SLOT_CAPACITY` | `max_replication_slots` is 0. When it is positive but every slot is taken, PostgreSQL itself refuses the connection with SQLSTATE `53400`. | `ALTER SYSTEM SET max_replication_slots = 10`, then restart. Each server uses two at once, one for change capture and one while it prepares, so allow for every server and for leftovers: `SELECT slot_name, active FROM pg_replication_slots` lists them, and `calque destroy` removes the ones Calque made. |
| `NO_WAL_SENDER_CAPACITY` | `max_wal_senders` is 0. | `ALTER SYSTEM SET max_wal_senders = 10`, then restart. Each server uses two at once, as it does slots, and every standby and every other replication client uses one. |
| `SUPERUSER_NOT_LEAST_PRIVILEGE` | The role in `CALQUE_DATABASE_URL` is a superuser. | Connect as the role from [The role](#the-role), which is not one. |
| `REPLICATION_PRIVILEGE_REQUIRED` | The role has no `REPLICATION` attribute and is not a member of `rds_replication`. | `ALTER ROLE calque_sync REPLICATION`. On RDS and Aurora, `GRANT rds_replication TO calque_sync`. |
| `SOURCE_IDENTITY_MISMATCH` | The database now reached is not the cluster and timeline the state directory enrolled: it was restored, promoted or replaced. | `calque destroy --state-dir <dir> --yes`, then start the server again. |
| `PUBLICATION_MISSING` | No publication has the name `--publication` gives. | `CREATE PUBLICATION calque_app FOR TABLE public.tasks`, or pass the publication's real name. |
| `PUBLICATION_OPERATION_MISSING` | The publication leaves out `INSERT`, `UPDATE`, `DELETE` or `TRUNCATE`. | `ALTER PUBLICATION calque_app SET (publish = 'insert, update, delete, truncate')` |
| `PUBLICATION_VIA_PARTITION_ROOT_UNSUPPORTED` | The publication sets `publish_via_partition_root`. | `ALTER PUBLICATION calque_app SET (publish_via_partition_root = false)` |
| `TABLE_MISSING`, `TABLE_NOT_INSPECTED` | A `--table` names no table in the database, or no table the inspection could read. | Write the table as `schema.name`, as `public.tasks`, and check it with `\dt public.*`. |
| `TABLE_NOT_IN_PUBLICATION` | The table exists but the publication does not list it. | `ALTER PUBLICATION calque_app ADD TABLE public.tasks` |
| `RELATION_KIND_UNSUPPORTED` | The table is a view, a partitioned table or a partition. | Enroll an ordinary table instead, such as a projection table that your application keeps in step. |
| `TABLE_NOT_PERMANENT` | The table is `UNLOGGED` or temporary. | `ALTER TABLE tasks SET LOGGED` |
| `PRIMARY_KEY_REQUIRED` | The table has no primary key. | `ALTER TABLE tasks ADD PRIMARY KEY (id)` |
| `NULLABLE_PRIMARY_KEY_INVALID` | A primary-key column allows null. | `ALTER TABLE tasks ALTER COLUMN id SET NOT NULL` |
| `PRIMARY_KEY_CODEC_UNSUPPORTED` | A key column has a type outside the key types above, such as `numeric` or `timestamptz`. | Change the column to a key type, as in `ALTER TABLE tasks ALTER COLUMN k TYPE text USING k::text`, or add a surrogate key: `ALTER TABLE tasks DROP CONSTRAINT tasks_pkey, ADD COLUMN id bigint GENERATED ALWAYS AS IDENTITY, ADD PRIMARY KEY (id)` |
| `PRIMARY_KEY_COLLATION_NONDETERMINISTIC` | A `text` or `varchar` key uses a nondeterministic collation. | `ALTER TABLE tasks ALTER COLUMN k TYPE text COLLATE "default"` |
| `REPLICA_IDENTITY_INSUFFICIENT` | The replica identity is `NOTHING`. | `ALTER TABLE tasks REPLICA IDENTITY DEFAULT` |
| `REPLICA_IDENTITY_INDEX_UNUSABLE` | The replica identity is `USING INDEX`, but no index carries it, as after the index was dropped. | `ALTER TABLE tasks REPLICA IDENTITY USING INDEX tasks_by_tenant_id`, naming a unique index on `NOT NULL` columns, or `ALTER TABLE tasks REPLICA IDENTITY DEFAULT` |
| `PUBLICATION_ROW_FILTER_UNSUPPORTED` | The publication lists the table with a `WHERE` clause. | Publish every row. `SET TABLE` replaces the list, so name every table: `ALTER PUBLICATION calque_app SET TABLE public.tasks, public.projects` |
| `ROW_LEVEL_SECURITY_ACTIVE` | Row-level security applies to Calque's role on the table: the role does not own it, or the table forces its policies on the owner too. | `ALTER ROLE calque_sync BYPASSRLS`, as a superuser or a role that has `BYPASSRLS` |
| `PUBLICATION_COLUMN_LIST_OMITS_KEY` | The publication's column list leaves out a column of the key. | Add the column to the collection's `columns`, or to the list, as in `ALTER PUBLICATION calque_app SET TABLE public.tasks (id, title), public.projects` |
| `PUBLICATION_COLUMN_LIST_WITH_FULL_IDENTITY` | The publication lists the columns of a table with `REPLICA IDENTITY FULL`, on which PostgreSQL then refuses every update and delete. | Publish the table whole, or `ALTER TABLE tasks REPLICA IDENTITY DEFAULT` |
| `TYPE_CODEC_UNSUPPORTED` | A column has a type outside the list above, such as an array or a range. | Leave the column out of the publication's column list, change the type, as in `ALTER TABLE tasks ALTER COLUMN tags TYPE jsonb USING to_jsonb(tags)`, or enroll a projection table without the column. |
| `GENERATED_COLUMN_UNSUPPORTED` | A published column is generated. | Leave it out of the publication's column list. For a stored one, `ALTER TABLE tasks ALTER COLUMN total DROP EXPRESSION` keeps its values in an ordinary column. PostgreSQL does not allow that on a virtual one: add an ordinary column, copy the values into it, drop the generated column and rename the new one. |
| `DATE_STYLE_UNSUPPORTED`, `TIME_ZONE_UNSUPPORTED`, `BYTEA_OUTPUT_UNSUPPORTED` | A connection pooler dropped the startup parameters Calque sends. | Connect to PostgreSQL directly, not through the pooler. |

`calque dev` and `calque serve` also refuse to start when PostgreSQL could not
hold every preparation they may run at once beside change capture. Each
preparation holds a replication slot, a WAL sender and 6 ordinary
connections. Change capture and serving hold one slot, one WAL sender and up
to 16 connections plus `--change-readers`, 8 by default: the connections that
read changes for browsers further behind than the server keeps in memory. A
server whose scope is source-wide runs one preparation at a time, so it needs
2 slots, 2 WAL senders and 30 connections. One whose scope is partitioned runs
up to `--max-tenant-builds`, 4 by default, so it needs 5, 5 and 48. The slots
and WAL senders must be free. The connections are checked against the lowest
of `max_connections` less the connections it reserves, the role's `CONNECTION
LIMIT` and the database's. Your application's connections count against the
same limits, so leave room for them.

On a plan that allows fewer connections, `--change-readers 1` brings a
source-wide server down to 23, and when fewer change readers would fit, the
refusal says how many. Browsers that read changes from PostgreSQL rather than
from that memory then wait for one another.

Two refusals come from PostgreSQL and carry no code. `must be owner of table
tasks`, from `CREATE PUBLICATION` in `psql`, means the role running it neither
owns the table nor belongs to a role that does: run it as the table's owner.
`permission denied for database app` means `calque_sync` lacks `CREATE` on it:
`GRANT CREATE ON DATABASE app TO calque_sync`. When `calque dev` or `calque
serve` finds its publication missing, it refuses with the `CREATE PUBLICATION`
statement for the owner to run if its role does not own every table, and names
the missing `CREATE` with the `GRANT` that fixes it.

A table name that `calque init` refuses is a different failure: a collection's
name has to match `^[a-z][a-z0-9]*(?:[._-][a-z0-9]+)*$`. Rename the table, or
enroll a projection table whose name does.
