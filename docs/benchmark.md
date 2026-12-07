# The benchmark

`pnpm bench` starts its own PostgreSQL 18 container, seeds 100k rows of
content-v1, a cut of the incident-operations fixture whose text columns hold drawn words
rather than padding, and has a release `calque dev` prepare its seven tables.
Chrome for Testing then loads the incident-operations page under Chrome's
emulation of a 100 Mbit/s link with 30 ms of latency, reaching `calque dev`
through Caddy over TLS and HTTP/2 under the page's own origin, at `/_calque/`,
as the self-hosted composition's edge serves `calque serve`.
`calque serve`'s grant verification and S3 store are not in the measured path.
Each cold sample is a new browser process with an empty cache, and ends at the
first presented frame that matches the reference picture of the complete page
and stays uncontradicted for 2 seconds. A realtime session then times each
probe from its PostgreSQL commit to the stable paint that shows it, under a
background write load. Every sample's working set is compared with PostgreSQL
row by row, and a run with a sample that differs fails.

A cold load is read against the time its own bytes need on the link. In the
published run, each of 30 cold loads moved a median 7.7 MB, which takes 618 ms
at 100 Mbit/s, and reached a complete stable paint in a median 747 ms. The
summary's `above_wire_ms` is that difference for each sample: a median 129 ms
and a p95 of 142 ms, spent on request round trips, digest checks, decoding,
indexing and painting. The run was directional.

Chrome's emulation leaves out TCP and TLS connection setup and TCP slow
start, so the emulated figure errs optimistic. On 2026-12-07, on the same
laptop, the same page read a median of about 750 ms under the emulation and
about 1,085 ms over a kernel-shaped link at the same 100 Mbit/s and 30 ms
round trip (`--network shaped:100/30`), also directional. Of the 335 ms
between them, about 75 ms is the page's own connection setup, 73 ms a second
cold connection, to calque's origin, for the artifact, and about 186 ms slow
start, with the page's scripts sharing the link. The artifact's decode ended
within 3 ms of its last byte under both. Those runs, and the published run
below, gave calque an origin of its own. Under the page's origin the artifact
comes over the page's connection, already warm: on the same laptop the
shaped first visit then painted about 119 ms sooner at the median, also
directional, and the bench has served calque there by default since.

## The published run

The run the README cites, `2026-10-31T22-17-18-799Z`, passed every
threshold. It ran on an Apple M5 Pro laptop (18 cores, 48 GiB, macOS 26.5.1)
while a container and other work kept its one-minute load average above 4,
so every number is directional.

| Measure                                         | Threshold   | Result                 |
| ----------------------------------------------- | ----------- | ---------------------- |
| Server preparation, slowest of 3                | < 10,000 ms | 1,466 ms               |
| Cold load to a complete stable paint, p95 of 30 | < 2,000 ms  | 760 ms (median 747 ms) |
| PostgreSQL commit to paint, p95 of 30           | < 250 ms    | 41 ms                  |
| PostgreSQL commit to paint, p99 of 30           | < 1,000 ms  | 45 ms                  |
| Background write load, source row changes/s     | ≥ 10,000    | 11,000                 |
| Peak browser process-tree RSS                   | ≤ 8 GiB     | 1.3 GiB                |
| Longest main-thread task                        | ≤ 50 ms     | none over 50 ms        |
| Filter and sort after the load, p95 of 30       | none        | 35 ms (median 26 ms)   |
| Bytes downloaded per cold load, median of 30    | none        | 7.7 MB                 |
| Time those bytes need at 100 Mbit/s, median     | none        | 618 ms                 |
| Above the wire, p95 of 30                       | none        | 142 ms (median 129 ms) |
| Peak browser process-tree RSS, an empty page    | none        | 0.89 GiB               |

The README's returning-visit figure, a median paint of 172.3 ms from the copy
the browser keeps against 719.3 ms for a returning page that downloads the
artifact again, compares runs under `--returning` and under
`--returning --no-stored-rows` with the same emulation, and is also
directional ([Returning visits](#returning-visits)).

## Running it

Fetch the pinned browser once, then run it:

```sh
pnpm bench:fetch-browser
pnpm bench
```

The run builds `calque` in release mode unless `--calque <path>` names a
binary, and PostgreSQL listens on 127.0.0.1 at `CALQUE_BENCH_POSTGRES_PORT`,
55521 by default. Each run writes `target/bench/<run id>/`: one JSON
record per sample under `samples/`, the run's `summary.json`, calque's logs,
and under `frames/` the pictures of any cold sample whose verdict is `DNC`:
one that did not reach a complete stable paint. The realtime record's
`calqueCpu` is the CPU time `ps` charged calque from the writer's start until
the page stopped publishing.

`pnpm bench -- --smoke` runs every step with fewer samples and judges nothing;
its run id ends in `-smoke`.

The host is read before and after every sample. A run during which another
container was running, or the one-minute load average went above 4, is
labeled directional in its summary, with the reasons.

## What a run checks besides its samples

Every session drives Chrome for Testing 154.0.8037.57. The run checks the
browser bundle's digest before it starts, and a session refuses a browser that
reports another version. The run fetches Caddy 2.11.4 into a shared cache and
checks it against its pins before it starts the edge.

After the realtime probes, the run times uncached fetches from the page and
fails unless the fastest took at least the emulated latency, so a run whose
emulation did not apply cannot pass.

Chrome stamps frames on its wall clock, which can drift against its monotonic
clock during a session. Each probe reads the drift at its start and maps its
frames through it, and is invalid only when the clock moves more than 5 ms
during the probe itself; such a probe is taken again, up to three times a
session. The realtime record's `series` samples calque's re-cut counter and
gauge and the log's entries and bytes after the newest cut once a second.

A run that loses its browser or page records why it may have: the jetsam
exits in macOS's unified log since 30 s before the loss, the host's free
memory, and, when the run was started with `DEBUG=pw:browser` and
`DEBUG_FILE=<path>`, the last lines Playwright's browser logger wrote, which
carry Chrome's exit code and signal. `summary.json` keeps them as
`browserExit`, whose cause reads `host-memory` when a jetsam wave or under 15%
free memory explains the loss, and `unknown` otherwise.

Before the reference pass the run waits up to 300 s for calque to log
`brotli-large-window artifact published`, the end of the line for its packed
and for its plain brotli artifact, and stops if the line does not come. It then
asks calque for one plan of its own and records the artifact it selects as the
summary's `calqueArtifact`. A run whose cold samples did not all ask for that
artifact and no other is not judged.

## What a run reports besides its thresholds

Four readings sit in `summary.json` beside the threshold table and enter no
verdict.

- `post_load_query_ms`: after each judged cold sample has reached its complete
  stable paint, the runner sets the events grid's Level control to `error` and
  its Order control to newest first, and times the first presented frame that
  shows the result and stays uncontradicted for 2 seconds, from the first
  `input` event's own timestamp. Frames are compared inside the events panel,
  12 px in from its edge, because the panel's border antialiases differently
  from one repaint to the next. The grid's
  controls, total and visible ids are then compared with PostgreSQL's, and a
  difference fails the run. The distribution is p50, p95, p99 and the slowest
  over the judged cold samples, with failures ranking above every number.
- `bytes.byPurpose`: each passed cold sample's encoded bytes on the wire,
  headers included, split into the bootstrap request, the artifact, the change
  requests and everything else. The artifact's request ends as canceled once
  the page has read it, and counts at its declared length. `bytes.wire` is the
  ledger's lower bound and reads well below this total. A page with its plan rendered into the document
  asks no bootstrap request.
- `above_wire_ms`: each cold sample's complete stable paint minus the time its
  `bytes.byPurpose.total` need on the run's link, at 8 bits a byte over the
  Mbit/s of the emulation or the kernel shaper. What remains is the request
  round trips, the digest checks, the decode, the index build and the paint.
  The distribution is p50, p95, p99 and the slowest over the cold samples, with
  failures ranking above every number. It is `null` under `--network off`,
  which sets no link rate. It enters no verdict.
- `empty_page_peak_rss_bytes`: peak browser process-tree RSS of five sessions
  that load `about:blank` in the same Chrome with the same flags, edge
  arguments and network profile, for 5 s each, to read beside
  `browser_process_tree_peak_rss_bytes`.

## Options

`--dataset` and `--network` set the conditions, and every record under
`samples/` names its dataset and network profile in `conditions`.

| Option | Effect |
| --- | --- |
| `--dataset <content-v1\|v1>` | Cut the rows from content-v1, the default, or from v1, whose text columns hold padding. |
| `--network <Mbit/s>/<latency ms>` | Chrome's own network emulation under every page, 100/30 by default. |
| `--network off` | No emulation. |
| `--network shaped:<Mbit/s>/<RTT ms>` | Shape loopback in the kernel through `calque-netshape` instead, and emulate nothing in Chrome. The page server then renders no bootstrap plan into the page, since its own request to calque would cross the shaped link; `renderedPlan` in `conditions` and in the summary's `plan` records which it did. |
| `--no-edge` | Reach the page and calque over plain HTTP/1.1, without Caddy. |
| `--own-origin` | Give the sync server an edge port, and an origin, of its own, instead of serving calque at `/_calque/` on the edge's page site. The browser then opens a second connection for the artifact and sends a CORS preflight before its first change request, and the shaper shapes both ports. A run of another sync server takes it, and a comparison passes it to every system's run, calque's included. |
| `--diagnostic` | Traced samples also record `blink.user_timing`, which carries the engine worker's marks, and V8's sampling profiler, and save their raw trace as `samples/traced-<n>.trace.json`; the state's `objects/` is copied into the run's directory after the last preparation. The realtime session traces its first 10 judged probes the same way into `samples/realtime.trace.json`, with the page built with source maps, and `pnpm bench:profile <run directory>` reads it: where the page's threads spent their time, and each probe's steps from its commit to its frame. |
| `--realtime-only` | One preparation and the realtime session, without cold samples. |
| `--background-clients <n>` | With `--realtime-only`: once the page has painted, n clients each bootstrap a plan and follow the change stream while the load and the probes run, on calque's default bounds. The session's record keeps their report. On macOS the session is void, and the clients stop, if the host denies a request for network memory or has half its mbuf pool in use. |
| `--background-qos utility` | With `--background-clients`: the clients' processes run under `taskpolicy -c utility` (macOS), below calque's, Chrome's and the edge's scheduling priority, with their sockets as they were. The session's record keeps the clamp and each process's priority as `ps` read it once the clients were ready. |
| `--load-rate <tx/s>` | With `--realtime-only`: the writer commits that many transactions a second instead of 220. |
| `--tail <transactions>` | Commit that many transactions after the artifact is cut and before the reference pass; see below. |
| `--recut-tail-ratio <ratio>` | Start calque with that `--recut-tail-ratio`; 0 turns re-cutting off. |
| `--recut-min-interval <seconds>` | Start calque with that `--recut-min-interval`. |
| `--recut-keep-ratio <ratio>` | Start calque with that `--recut-keep-ratio`; 0 keeps only the newest cut. |
| `--no-stored-rows` | Start calque with `--no-stored-rows`, so its plans carry no key and no page keeps its rows between visits. |
| `--returning` | Make every warm-up, judged and traced sample a returning visit; see below. |
| `--between-visits <transactions>` | With `--returning`: commit that many write transactions, an even number, between each sample's two visits; see below. |
| `--schema-change <config-add\|rewrite-whole\|rename-suspend>` | Make every warm-up, judged and traced sample a schema sample, in which a live page goes through that schema change under the write load; see below. |
| `--hold-until-logged <text>` | Hold the reference pass and every sample after it until calque logs a line containing `text`, or for 300 s, in place of the wait for the artifact's publication. The run goes on whether or not the line came, and the summary's `hold` records how long it held. |
| `--postgres-bin <dir>` | Run PostgreSQL 18 from the binaries in `dir`, in a temporary cluster with the container's superuser, database, flags and `docker/postgres-init`, for a host whose Docker does not answer. |

A run under `--diagnostic`, `--network shaped:…`, `--realtime-only`,
`--postgres-bin`, `--no-edge`, `--own-origin`, `--background-clients`,
`--background-qos`, `--load-rate`, `--tail`, `--recut-tail-ratio`,
`--recut-min-interval`, `--recut-keep-ratio`, `--no-stored-rows`,
`--returning`, `--between-visits` or `--schema-change` is never judged: its
`passes` is false whatever its rows say, its summary is labeled directional
with the reasons, and its run id carries a suffix for each (`-diagnostic`,
`-shaped`, `-realtime`, `-native-postgres`, `-no-edge`, `-own-origin`,
`-background-<n>`, `-utility`, `-load-<tx/s>`, `-tail-<transactions>`,
`-recut-ratio-<ratio>`, `-recut-interval-<seconds>`, `-keep-ratio-<ratio>`,
`-no-stored-rows`, `-returning`, `-between-<transactions>`, `-schema-<case>`).

## Returning visits

A page keeps its working set between visits unless calque runs with
`--no-stored-rows`. Each cold sample still loads in a fresh context with an
empty HTTP cache; after its stable paint is judged, a page that is storing
its artifact gets up to 10 s to mark `calque:store:written` before its
readings are taken. Under `--returning`, each sample first takes an
unmeasured visit in a new profile directory, under the same network
emulation, that reaches the stable paint and, where the page stores rows,
its store's outcome. The browser closes, and the sample is the visit of a
browser launched again on that directory. The page server then serves the
build's hashed `assets/` with `Cache-Control: public, max-age=31536000,
immutable`, as a deployment does, and passes the page request's `Cookie`
header to `renderBootstrap`. Every sample's record keeps `storedRows`:
whether the rendered plan carried a key, the store's marks, the time from the
stable paint to `calque:store:written`, the artifact requests in its ledger,
and whether its resource timing shows every script under `assets/` taken from
Chrome's HTTP cache (a worker's script answers outside the page's ledger); a
returning sample's record also keeps its `firstVisit`. The summary's
`storedRows` names the judged cold samples for each.

`--between-visits <transactions>` commits that many write transactions after
a returning sample's first browser closes and before the second launches.
Each of the first half prepends one character to the titles and bodies the
load's transaction of the same number would rewrite, and each of the second
half removes it, so the source ends where it began and the reference pass
still holds. The sample then waits until calque has appended every transaction,
re-cut at least once, and stopped re-cutting as `--tail` waits, asks for a
plan again so its object is judged against the newest cut, and keeps
`betweenVisits` in its record: the writes, the re-cuts, the tail past the
newest cut, the entries calque's log retains, and the state directory's size.

## Schema samples

`--schema-change <case>` takes a live page through one of three schema
changes. calque dev reads a copy of the incidents configuration in the run's
directory.
Before calque dev enrolls the source, `config-add` adds a nullable
`incidents.issues.triage_note` that the configuration does not name, and
`rewrite-whole` sets `incidents.memberships` to `REPLICA IDENTITY FULL`.

Each sample loads a fresh page to a settled paint whose grid matches the
reference, runs the realtime write load for 10 s, then makes the change while
the load runs. `config-add` renames over calque's a configuration that names
`triage_note` in the collection and in the writable columns of the command
that inserts into it. `rewrite-whole` runs `ALTER TABLE incidents.memberships
ALTER COLUMN role TYPE text USING upper(role)`. `rename-suspend` renames
`incidents.issues.priority` and renames it back 10 s later. The sample ends at
the grid's stable paint of the reference picture after the client's last
return to `ready`, the frame on screen at that return counting as presented
then, within 120 s of the change (of the second rename). Its `recovery_ms`
runs from the change to that paint. The load then stops, the page drains, and
the oracle compares it with PostgreSQL. A judged sample that is `INVALID_RUN`
for the instrument's reasons alone is taken again, as a cold sample is. It
keeps its record with `retaken` true and `reached_ms`: from the change to its
match, or, when a dropped-frame signal stopped the match, to the earliest
frame showing PostgreSQL's state. The summary's `schema.secondReading` counts
each slot such a sample left at that value.

The record keeps the client's status log, calque's log from the change on
with the move's times read from it, the engagement the experiment gates on,
the page's `/v1/bootstrap` answers with the schema generation each plan
names, and in `load_before` how many of the load's transactions PostgreSQL
committed in the 10 s before the change. The page reads each answer from a copy of its body, since Chrome may
drop a body before DevTools asks for it. `config-add` and `rewrite-whole` are
then undone, and the next sample starts once calque serves the generation
after. After the last sample the run takes a second reference pass for the
realtime session, since the load has moved the issue panel.

## Replaying a long tail

A cold load replays every transaction committed since the newest artifact was
cut. `--tail <transactions>` commits that many of the load's transactions
after the artifact is cut; such a run is never judged. The run then waits
until calque has stopped re-cutting: no re-cut or encode in progress, a tail
below calque's threshold, and the same re-cut count and tail on two readings
2 s apart. Its summary's `recut` records the re-cuts, the tail left, and for
each re-cut the wall time, calque's CPU and peak RSS, and the state
directory's size from just before it started until its encodes finished. If
calque re-cut, the run asks for a plan again and judges its cold samples
against the newest artifact; otherwise every page catches up through the
whole tail before it is ready. Calque re-cuts under `--recut-tail-ratio`
above 0, 1/32 by default; the arms below that replay the whole tail pass
`--recut-tail-ratio 0`.

With 10,000 transactions to replay, about 45 s of the benchmark's write load
of 220 transactions a second, twelve cold samples from four runs
of `pnpm bench -- --smoke --tail 10000 --recut-tail-ratio 0` reached a
complete stable paint in a median 1,751.1 ms, against 747.0 ms for
`pnpm bench -- --smoke --recut-tail-ratio 0`. With
`--recut-tail-ratio 0.03125 --recut-min-interval 60` calque re-cut once after
the tail, and the median was 750.6 ms. The numbers are directional. A second
set of directional runs repeated the same arms with a re-cut's build and
encodes in the background class: 1,776.5 ms with the tail, 760.7 ms with none, and 755.1 ms when calque re-cut once or twice
after the tail.
Before the catch-up's responses were compressed with zstd, the same tail
took a median 3,459.9 ms, also directional.
