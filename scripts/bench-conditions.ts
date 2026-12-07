/** The conditions a bench run takes: its command-line options, dataset, network and sample counts, and the records that name them. */
import { resolve } from "node:path";
import type { BackgroundQos } from "./bench-background.ts";
import { edgeRecord } from "./bench-edge.ts";
import {
  parseShapedNetwork,
  SHAPED_PREFIX,
  shapedFloorMs,
  type ShapedNetwork,
} from "./bench-netshape.ts";
import {
  type DatasetName,
  DATASETS,
  LOAD_TRANSACTIONS_PER_SECOND,
} from "./bench-oracle.ts";
import type { OracleMode } from "./bench-page.ts";

export interface BenchOptions {
  readonly smoke: boolean;
  readonly calque: string | null;
  /** `--dataset <name>`: the dataset the rows are cut from. */
  readonly dataset: DatasetName;
  /**
   * `--network <profile>`: the emulated network, the kernel-shaped one, or
   * null for none.
   */
  readonly network: NetworkProfile | ShapedNetwork | null;
  /** `--diagnostic`: keep the raw traces and the artifact, and judge nothing. */
  readonly diagnostic: boolean;
  /**
   * `--hold-until-logged <text>`: what the serving calque logs before the
   * reference pass starts, or null to hold for what `holdText` names.
   */
  readonly holdUntilLogged: string | null;
  /**
   * `--realtime-only`: one preparation, the reference pass and the realtime
   * session, and no cold sample.
   */
  readonly realtimeOnly: boolean;
  /**
   * `--postgres-bin <dir>`: the directory of the PostgreSQL 18 binaries the
   * run makes its own cluster with, or null for the `postgres:18` container.
   */
  readonly postgresBin: string | null;
  /**
   * Whether the browser reaches the page and calque through the pinned Caddy
   * edge with TLS and HTTP/2; `--no-edge` reaches both over plain HTTP/1.1.
   */
  readonly edge: boolean;
  /**
   * Whether the edge serves calque under the page's origin, at
   * `SAME_ORIGIN_PATH` on the page's site, so the browser reaches the page
   * and calque over one connection (`bench-edge.ts`): the production default,
   * whenever the edge runs. `--own-origin` gives the sync server an edge port
   * of its own instead, which a comparison passes to every system's run.
   */
  readonly sameOrigin?: true;
  /**
   * `--background-clients <n>`: n clients, each holding a plan and following
   * the change stream through the realtime session.
   */
  readonly backgroundClients?: number;
  /**
   * `--background-qos utility`: the background clients' processes run under
   * `taskpolicy -c utility`, below calque's, the page's and the edge's
   * scheduling priority, with their sockets as they were.
   */
  readonly backgroundQos?: BackgroundQos;
  /**
   * `--load-rate <tx/s>`: the writer's transactions a second in place of
   * `LOAD_TRANSACTIONS_PER_SECOND`.
   */
  readonly loadRate?: number;
  /**
   * `--bootstrap-probe <n>`: bootstrap requests posted beside the realtime
   * page, n of each round's for part of its tables (`bench-bootstrap-probe.ts`).
   */
  readonly bootstrapProbe?: number;
  /**
   * `--cold-under-load`: after its probes, the realtime session takes cold
   * samples while its writes go on (`bench-under-load.ts`).
   */
  readonly coldUnderLoad?: true;
  /** `--probe-split`: a tap stamps each probe's row leaving calque or the candidate (`bench-tap.ts`). */
  readonly probeSplit?: true;
  /**
   * `--burst <n>`: n first visits opened at once beside three first visits
   * under the load (`--cold-under-load`) or beside the first three cold
   * samples' catch-up of a tail (`--tail`), each caught up to its fence
   * outside a browser (`bench-burst.ts`).
   */
  readonly burst?: number;
  /**
   * `--tail <transactions>`: the load's transactions committed after the hold
   * and before the reference pass, so every page catches up through them from
   * the artifact's cut.
   */
  readonly tail?: number;
  /**
   * `--recut-tail-ratio <ratio>`: the tail, in bytes per decoded artifact
   * byte, at which `calque dev` cuts its artifact again, in place of its
   * default.
   */
  readonly recutTailRatio?: number;
  /**
   * `--recut-min-interval <seconds>`: the least time between two of
   * `calque dev`'s cuts, in place of its default.
   */
  readonly recutMinIntervalSeconds?: number;
  /**
   * `--recut-keep-ratio <ratio>`: the log after an older cut, in bytes per
   * decoded byte of the newest artifact, up to which `calque dev` keeps that
   * cut, in place of its default.
   */
  readonly recutKeepRatio?: number;
  /**
   * Whether `calque dev` gives each plan the key a page stores its rows
   * under; `--no-stored-rows` passes its flag of that name.
   */
  readonly storedRows: boolean;
  /**
   * Whether a first visit's catch-up is folded; `--no-compacted-catch-up`
   * passes `calque dev` its flag of that name.
   */
  readonly compactedCatchUp: boolean;
  /**
   * `--returning`: every warm-up, judged and traced sample is a returning
   * visit, measured on a browser launched again on the profile one
   * unmeasured visit filled.
   */
  readonly returning: boolean;
  /**
   * `--between-visits <transactions>`, under `--returning`: the write
   * transactions committed between each sample's two visits
   * (`betweenVisitsSql`), an even number.
   */
  readonly betweenVisits?: number;
  /**
   * `--schema-change <case>`: every warm-up, judged and traced sample is a
   * schema sample (`bench-schema.ts`), in which the page lives through the
   * case's schema change under the write load.
   */
  readonly schemaChange?: SchemaChange;
  /**
   * `--candidate <module>`: the server the run measures in place of the
   * host's `calque dev`, as the module's default export
   * (`bench-candidate.ts`) names it. `service` is set once the run has
   * loaded it: whether it is another sync server rather than `calque dev`.
   */
  readonly candidate: {
    readonly module: string;
    readonly service?: boolean;
    readonly edgeEncode?: boolean;
  } | null;
  /**
   * `--judged <n>`: the judged cold samples and the judged probes, each in
   * place of the full run's 30, with one traced sample.
   */
  readonly judged?: number;
  /** `--probes <n>`: the judged probes, in place of the full run's or `--judged`'s. */
  readonly probes?: number;
  /** `--empty-pages <n>`: the blank-page sessions, in place of the full run's 5. */
  readonly emptyPages?: number;
  /** `--preparations <n>`: the preparations, in place of the full run's 3. */
  readonly preparations?: number;
  /**
   * `--plant-delay <ms>`: the page server holds each rendered page this long
   * before answering, a known slowdown for checking an A/B comparison
   * (`bench-ab.ts`).
   */
  readonly plantDelay?: number;
  /**
   * `--oracle <digest|full|check>`: how the page oracle reads a page
   * (`OracleMode`); `full`, the alpha benchmark's row-by-row oracle, unless
   * named. `digest` and `check` are not that oracle, and `check` reads every
   * page twice, so a judged visit's post-load query starts later.
   */
  readonly oracle?: OracleMode;
  /**
   * `--first-set`: each preparation of a calque candidate also reads the
   * complete set once calque is ready, from the first artifact it publishes,
   * before it holds for its brotli publication as every run does.
   */
  readonly firstSet?: true;
  /**
   * `--page-writes <ms>`: the realtime page updates one issue every ms, from
   * its warm-up probes until the load stops.
   */
  readonly pageWrites?: number;
  /**
   * `--early-visits <n>`: after the reference pass, n times, calque prepared
   * again on empty storage, held as the run's preparations are, then at once
   * one cold visit, while any encode it starts after the hold still runs.
   */
  readonly earlyVisits?: number;
}

/** The schema changes `--schema-change` takes. */
export const SCHEMA_CHANGES = Object.freeze([
  "config-add",
  "rewrite-whole",
  "rename-suspend",
] as const);

export type SchemaChange = (typeof SCHEMA_CHANGES)[number];

/** A shaped rate in both directions, and latency added before each response. */
interface NetworkProfile {
  readonly megabitsPerSecond: number;
  readonly latencyMs: number;
}

/** The conditions a run takes unless told otherwise. */
const DEFAULT_DATASET: DatasetName = "content-v1";

export const DEFAULT_NETWORK: NetworkProfile = Object.freeze({
  megabitsPerSecond: 100,
  latencyMs: 30,
});

export const NETWORK_CAVEAT =
  "Chrome's network emulation models no TCP or TLS connection setup, no TCP slow start and no loss, so an emulated cold number errs optimistic, even though it serializes the browser's native decode with the wire (measured on Chromium 149) where a real link keeps receiving. It adds its latency before a response starts, not to a response already open, so every live batch after a streamed response's first skips the one-way time a real link adds, and an emulated realtime number errs optimistic by about half the round trip.";

/** `off`, `<Mbit/s>/<latency ms>`, or `shaped:<Mbit/s>/<RTT ms>`. */
export function parseNetwork(
  text: string,
): NetworkProfile | ShapedNetwork | null {
  if (text === "off") return null;
  if (text.startsWith(SHAPED_PREFIX))
    return parseShapedNetwork(text.slice(SHAPED_PREFIX.length));
  const match = /^(\d+(?:\.\d+)?)\/(\d+(?:\.\d+)?)$/u.exec(text);
  if (!match || Number(match[1]) <= 0)
    throw new Error(
      "--network takes off or <Mbit/s>/<latency ms>, like 100/30, or shaped:<Mbit/s>/<RTT ms>, like shaped:500/20",
    );
  return { megabitsPerSecond: Number(match[1]), latencyMs: Number(match[2]) };
}

/**
 * Refuses another sync server under the page's origin, once the run has
 * loaded its candidate: the edge serves only calque there, and a comparison
 * gives every system the same topology by passing `--own-origin` to each.
 */
export function checkOrigin(
  options: Pick<BenchOptions, "sameOrigin" | "candidate">,
): void {
  if (options.sameOrigin === true && options.candidate?.service === true)
    throw new Error(
      "the edge serves only calque under the page's origin, so another sync server's run takes --own-origin, and a comparison passes it to every system's run",
    );
}

/** Whether the run gives the sync server an edge port, and origin, of its own. */
export function hasOwnOrigin(
  options: Pick<BenchOptions, "edge" | "sameOrigin">,
): boolean {
  return options.edge && options.sameOrigin !== true;
}

/** The reasons a run is never judged; each also labels it directional. */
export function unjudgedReasons(options: BenchOptions): string[] {
  return [
    ...(options.diagnostic ? ["diagnostic run"] : []),
    ...(options.network !== null && "shaper" in options.network
      ? ["kernel-shaped second reading"]
      : []),
    ...(options.realtimeOnly ? ["realtime only"] : []),
    ...(options.oracle === "check"
      ? ["each page read twice by the oracle"]
      : []),
    ...(options.oracle === "digest"
      ? ["unjudged pages read by digest, not row by row"]
      : []),
    ...(options.postgresBin === null
      ? []
      : ["PostgreSQL outside its container"]),
    ...(options.edge ? [] : ["no production edge"]),
    ...(options.backgroundClients === undefined
      ? []
      : [`${String(options.backgroundClients)} background clients`]),
    ...(options.backgroundQos === undefined
      ? []
      : [`background clients at ${options.backgroundQos} QoS`]),
    ...(options.loadRate === undefined
      ? []
      : [
          `load of ${String(options.loadRate)} transactions/s, not ${String(LOAD_TRANSACTIONS_PER_SECOND)}`,
        ]),
    ...(options.bootstrapProbe === undefined
      ? []
      : [`bootstrap probe with ${String(options.bootstrapProbe)} narrow sets`]),
    ...(options.coldUnderLoad ? ["cold samples under the load"] : []),
    ...(options.pageWrites === undefined
      ? []
      : [`page writing every ${String(options.pageWrites)} ms`]),
    ...(options.probeSplit ? ["probes split by a tap"] : []),
    ...(hasOwnOrigin(options) ? ["sync server on its own origin"] : []),
    ...(options.earlyVisits === undefined
      ? []
      : [
          `${String(options.earlyVisits)} early visits, each on a preparation of its own`,
        ]),
    ...(options.burst === undefined
      ? []
      : [`bursts of ${String(options.burst)} first visits`]),
    ...(options.tail === undefined
      ? []
      : [
          `${String(options.tail)} transactions written before the reference pass`,
        ]),
    ...(options.recutTailRatio === undefined
      ? []
      : [`re-cut at a tail ratio of ${String(options.recutTailRatio)}`]),
    ...(options.recutMinIntervalSeconds === undefined
      ? []
      : [`re-cut at most every ${String(options.recutMinIntervalSeconds)} s`]),
    ...(options.recutKeepRatio === undefined
      ? []
      : [
          `older cuts kept to a log ratio of ${String(options.recutKeepRatio)}`,
        ]),
    ...(options.storedRows ? [] : ["no stored rows"]),
    ...(options.compactedCatchUp ? [] : ["no compacted catch-up"]),
    ...(options.returning ? ["returning visits"] : []),
    ...(options.betweenVisits === undefined
      ? []
      : [
          `${String(options.betweenVisits)} write transactions between the visits`,
        ]),
    ...(options.schemaChange === undefined
      ? []
      : [`schema samples (${options.schemaChange})`]),
    ...(options.firstSet
      ? ["a first complete set read while calque encodes"]
      : []),
    ...(options.plantDelay === undefined
      ? []
      : [`each page held ${String(options.plantDelay)} ms`]),
  ];
}

/**
 * The profile Chrome emulates: none under `--network off` or under the kernel
 * shaper, so the two are never stacked.
 */
export function emulatedNetwork(
  network: BenchOptions["network"],
): NetworkProfile | null {
  return network === null || "shaper" in network ? null : network;
}

/**
 * Whether the page server renders a bootstrap plan into every page, as an
 * application's backend does. Not under the kernel shaper: there its own
 * request to calque crosses the shaped link, and a rendered plan gains time
 * only for a backend close to the Calque server. A calque candidate's run
 * behind the edge renders one under the shaper too: there the page server
 * reaches calque on its loopback address, beside it and outside the shaped
 * link. Another sync server's page carries no plan.
 */
export function rendersPlan(
  options: Pick<BenchOptions, "network"> &
    Partial<Pick<BenchOptions, "candidate" | "edge">>,
): boolean {
  if (options.candidate?.service === true) return false;
  return (
    options.network === null ||
    !("shaper" in options.network) ||
    (options.candidate != null && options.edge === true)
  );
}

const USAGE =
  "usage: pnpm bench [-- --smoke] [--calque <path>] [--dataset <content-v1|v1>] [--network <off|Mbit/s/latency ms|shaped:Mbit/s/RTT ms>] [--diagnostic] [--hold-until-logged <text>] [--realtime-only] [--postgres-bin <dir>] [--no-edge] [--own-origin] [--background-clients <n>] [--background-qos utility] [--load-rate <tx/s>] [--bootstrap-probe <narrow sets>] [--cold-under-load] [--probe-split] [--burst <first visits>] [--tail <transactions>] [--recut-tail-ratio <ratio>] [--recut-min-interval <seconds>] [--recut-keep-ratio <ratio>] [--no-stored-rows] [--no-compacted-catch-up] [--returning] [--between-visits <transactions>] [--schema-change <config-add|rewrite-whole|rename-suspend>] [--candidate <module>] [--judged <n>] [--probes <n>] [--empty-pages <n>] [--preparations <n>] [--plant-delay <ms>] [--oracle <digest|full|check>] [--first-set] [--page-writes <ms>] [--early-visits <n>]";

export function parseBenchArguments(
  arguments_: readonly string[],
): BenchOptions {
  const rest = arguments_[0] === "--" ? arguments_.slice(1) : arguments_;
  let smoke = false;
  let calque: string | null = null;
  let dataset: DatasetName | null = null;
  let network: BenchOptions["network"] | undefined;
  let diagnostic = false;
  let holdUntilLogged: string | null = null;
  let realtimeOnly = false;
  let postgresBin: string | null = null;
  let edge = true;
  let ownOrigin = false;
  let backgroundClients: number | null = null;
  let backgroundQos: BackgroundQos | null = null;
  let loadRate: number | null = null;
  let bootstrapProbe: number | null = null;
  let coldUnderLoad = false;
  let probeSplit = false;
  let burst: number | null = null;
  let tail: number | null = null;
  let recutTailRatio: number | null = null;
  let recutMinIntervalSeconds: number | null = null;
  let recutKeepRatio: number | null = null;
  let storedRows = true;
  let compactedCatchUp = true;
  let returning = false;
  let betweenVisits: number | null = null;
  let schemaChange: SchemaChange | null = null;
  let candidate: BenchOptions["candidate"] = null;
  let judged: number | null = null;
  let probes: number | null = null;
  let emptyPages: number | null = null;
  let preparations: number | null = null;
  let plantDelay: number | null = null;
  let oracle: OracleMode | null = null;
  let firstSet = false;
  let pageWrites: number | null = null;
  let earlyVisits: number | null = null;
  const value = (index: number) => {
    const next = rest[index + 1];
    if (next === undefined || next.startsWith("--")) throw new Error(USAGE);
    return next;
  };
  for (let index = 0; index < rest.length; index += 1) {
    const argument = rest[index];
    if (argument === "--smoke" && !smoke) smoke = true;
    else if (argument === "--calque" && calque === null) {
      calque = resolve(value(index));
      index += 1;
    } else if (argument === "--dataset" && dataset === null) {
      const name = value(index);
      dataset =
        (Object.keys(DATASETS) as DatasetName[]).find(
          (candidate) => candidate === name,
        ) ?? null;
      if (dataset === null) throw new Error(USAGE);
      index += 1;
    } else if (argument === "--network" && network === undefined) {
      network = parseNetwork(value(index));
      index += 1;
    } else if (argument === "--diagnostic" && !diagnostic) diagnostic = true;
    else if (argument === "--hold-until-logged" && holdUntilLogged === null) {
      holdUntilLogged = value(index);
      if (holdUntilLogged.trim() === "") throw new Error(USAGE);
      index += 1;
    } else if (argument === "--realtime-only" && !realtimeOnly)
      realtimeOnly = true;
    else if (argument === "--postgres-bin" && postgresBin === null) {
      postgresBin = resolve(value(index));
      index += 1;
    } else if (argument === "--no-edge" && edge) edge = false;
    else if (argument === "--own-origin" && !ownOrigin) ownOrigin = true;
    else if (
      argument === "--background-clients" &&
      backgroundClients === null
    ) {
      backgroundClients = parseClientCount(value(index));
      index += 1;
    } else if (argument === "--background-qos" && backgroundQos === null) {
      if (value(index) !== "utility") throw new Error(USAGE);
      backgroundQos = "utility";
      index += 1;
    } else if (argument === "--load-rate" && loadRate === null) {
      loadRate = parseLoadRate(value(index));
      index += 1;
    } else if (argument === "--bootstrap-probe" && bootstrapProbe === null) {
      bootstrapProbe = parseBootstrapProbe(value(index));
      index += 1;
    } else if (argument === "--cold-under-load" && !coldUnderLoad)
      coldUnderLoad = true;
    else if (argument === "--probe-split" && !probeSplit) probeSplit = true;
    else if (argument === "--burst" && burst === null) {
      burst = parseClientCount(value(index));
      index += 1;
    } else if (argument === "--tail" && tail === null) {
      tail = parseTail(value(index));
      index += 1;
    } else if (argument === "--recut-tail-ratio" && recutTailRatio === null) {
      recutTailRatio = parseRecutTailRatio(value(index));
      index += 1;
    } else if (
      argument === "--recut-min-interval" &&
      recutMinIntervalSeconds === null
    ) {
      recutMinIntervalSeconds = parseRecutMinInterval(value(index));
      index += 1;
    } else if (argument === "--recut-keep-ratio" && recutKeepRatio === null) {
      recutKeepRatio = parseRecutKeepRatio(value(index));
      index += 1;
    } else if (argument === "--no-stored-rows" && storedRows)
      storedRows = false;
    else if (argument === "--no-compacted-catch-up" && compactedCatchUp)
      compactedCatchUp = false;
    else if (argument === "--returning" && !returning) returning = true;
    else if (argument === "--between-visits" && betweenVisits === null) {
      betweenVisits = parseBetweenVisits(value(index));
      index += 1;
    } else if (argument === "--schema-change" && schemaChange === null) {
      const name = value(index);
      schemaChange =
        SCHEMA_CHANGES.find((candidate) => candidate === name) ?? null;
      if (schemaChange === null) throw new Error(USAGE);
      index += 1;
    } else if (argument === "--candidate" && candidate === null) {
      candidate = { module: resolve(value(index)) };
      index += 1;
    } else if (argument === "--judged" && judged === null) {
      judged = parseJudged(value(index));
      index += 1;
    } else if (argument === "--probes" && probes === null) {
      probes = parseProbes(value(index));
      index += 1;
    } else if (argument === "--empty-pages" && emptyPages === null) {
      emptyPages = parseEmptyPages(value(index));
      index += 1;
    } else if (argument === "--preparations" && preparations === null) {
      preparations = parsePreparations(value(index));
      index += 1;
    } else if (argument === "--plant-delay" && plantDelay === null) {
      plantDelay = parsePlantDelay(value(index));
      index += 1;
    } else if (argument === "--oracle" && oracle === null) {
      const mode = value(index);
      oracle = ORACLE_MODES.find((candidate) => candidate === mode) ?? null;
      if (oracle === null) throw new Error(USAGE);
      index += 1;
    } else if (argument === "--first-set" && !firstSet) {
      firstSet = true;
    } else if (argument === "--page-writes" && pageWrites === null) {
      pageWrites = parsePageWrites(value(index));
      index += 1;
    } else if (argument === "--early-visits" && earlyVisits === null) {
      earlyVisits = parseEarlyVisits(value(index));
      index += 1;
    } else throw new Error(USAGE);
  }
  // The clients follow the realtime session, and would load every cold sample.
  if (backgroundClients !== null && !realtimeOnly)
    throw new Error(
      "--background-clients follows the realtime session, so it needs --realtime-only",
    );
  if (backgroundQos !== null && backgroundClients === null)
    throw new Error(
      "--background-qos places the background clients, so it needs --background-clients",
    );
  if (loadRate !== null && !realtimeOnly)
    throw new Error(
      "--load-rate sets the realtime session's writer, so it needs --realtime-only",
    );
  if (bootstrapProbe !== null && !realtimeOnly)
    throw new Error(
      "--bootstrap-probe posts beside the realtime session, so it needs --realtime-only",
    );
  if (pageWrites !== null && !realtimeOnly)
    throw new Error(
      "--page-writes writes from the realtime page, so it needs --realtime-only",
    );
  if (coldUnderLoad && !realtimeOnly)
    throw new Error(
      "--cold-under-load samples during the realtime session's writes, so it needs --realtime-only",
    );
  if (burst !== null && !coldUnderLoad && tail === null)
    throw new Error(
      "--burst opens first visits beside the first visits under the load or beside the cold samples' catch-up of a tail, so it needs --cold-under-load or --tail",
    );
  if (tail !== null && realtimeOnly)
    throw new Error(
      "--tail is caught up by the cold samples, so it takes no --realtime-only",
    );
  if (ownOrigin && !edge)
    throw new Error(
      "--own-origin gives the sync server an edge port of its own, so it needs the edge",
    );
  if (probeSplit && (!edge || (dataset ?? DEFAULT_DATASET) !== "content-v1"))
    throw new Error(
      "--probe-split taps the edge's sync site and finds a probe by its content-v1 message, so it needs the edge and content-v1",
    );
  if (returning && realtimeOnly)
    throw new Error(
      "--returning changes the cold samples, so it takes no --realtime-only",
    );
  if (betweenVisits !== null && !returning)
    throw new Error(
      "--between-visits writes between a sample's two visits, so it needs --returning",
    );
  if (schemaChange !== null && (realtimeOnly || returning || tail !== null))
    throw new Error(
      "--schema-change makes every cold sample a schema sample, so it takes no --realtime-only, --returning or --tail",
    );
  if (
    earlyVisits !== null &&
    (realtimeOnly || returning || tail !== null || schemaChange !== null)
  )
    throw new Error(
      "--early-visits takes first visits of its own, so it takes no --realtime-only, --returning, --tail or --schema-change",
    );
  if (judged !== null && smoke)
    throw new Error(
      "--judged sets a full run's samples, so it takes no --smoke",
    );
  if (probes !== null && smoke)
    throw new Error(
      "--probes sets a full run's probes, so it takes no --smoke",
    );
  if (firstSet && candidate === null)
    throw new Error(
      "--first-set reads a candidate's complete set, so it needs --candidate",
    );
  // A candidate runs in the Docker VM beside the run's PostgreSQL container,
  // and is measured on what every candidate shares.
  if (candidate !== null) {
    const refused = [
      ...(calque === null ? [] : ["--calque"]),
      ...(postgresBin === null ? [] : ["--postgres-bin"]),
      ...(backgroundClients === null ? [] : ["--background-clients"]),
      ...(bootstrapProbe === null ? [] : ["--bootstrap-probe"]),
      ...(burst === null ? [] : ["--burst"]),
      ...(tail === null ? [] : ["--tail"]),
      ...(schemaChange === null ? [] : ["--schema-change"]),
      ...(pageWrites === null ? [] : ["--page-writes"]),
    ];
    if (refused.length > 0)
      throw new Error(
        `--candidate runs a server in a container beside the run's PostgreSQL container, so it takes no ${refused.join(", ")}`,
      );
  }
  if (
    plantDelay !== null &&
    !rendersPlan({
      network: network === undefined ? DEFAULT_NETWORK : network,
      candidate,
      edge,
    })
  )
    throw new Error(
      "--plant-delay holds the page server's rendering of the plan, so it needs a run whose page renders one",
    );
  return {
    smoke,
    calque,
    dataset: dataset ?? DEFAULT_DATASET,
    network: network === undefined ? DEFAULT_NETWORK : network,
    diagnostic,
    holdUntilLogged,
    realtimeOnly,
    postgresBin,
    edge,
    ...(edge && !ownOrigin ? { sameOrigin: true as const } : {}),
    ...(backgroundClients === null ? {} : { backgroundClients }),
    ...(backgroundQos === null ? {} : { backgroundQos }),
    ...(loadRate === null ? {} : { loadRate }),
    ...(bootstrapProbe === null ? {} : { bootstrapProbe }),
    ...(coldUnderLoad ? { coldUnderLoad: true as const } : {}),
    ...(probeSplit ? { probeSplit: true as const } : {}),
    ...(burst === null ? {} : { burst }),
    ...(tail === null ? {} : { tail }),
    ...(recutTailRatio === null ? {} : { recutTailRatio }),
    ...(recutMinIntervalSeconds === null ? {} : { recutMinIntervalSeconds }),
    ...(recutKeepRatio === null ? {} : { recutKeepRatio }),
    storedRows,
    compactedCatchUp,
    returning,
    ...(betweenVisits === null ? {} : { betweenVisits }),
    ...(schemaChange === null ? {} : { schemaChange }),
    candidate,
    ...(judged === null ? {} : { judged }),
    ...(probes === null ? {} : { probes }),
    ...(emptyPages === null ? {} : { emptyPages }),
    ...(preparations === null ? {} : { preparations }),
    ...(plantDelay === null ? {} : { plantDelay }),
    ...(oracle === null ? {} : { oracle }),
    ...(firstSet ? { firstSet: true as const } : {}),
    ...(pageWrites === null ? {} : { pageWrites }),
    ...(earlyVisits === null ? {} : { earlyVisits }),
  };
}

/** `--early-visits`'s value: a whole number of visits from 1 to 30. */
export function parseEarlyVisits(text: string): number {
  const count = /^[0-9]+$/u.test(text) ? Number(text) : Number.NaN;
  if (!Number.isSafeInteger(count) || count < 1 || count > 30)
    throw new Error(
      "--early-visits takes a whole number of visits from 1 to 30",
    );
  return count;
}

/** `--page-writes`'s value: a whole number of milliseconds from 100 to 60,000. */
export function parsePageWrites(text: string): number {
  const ms = /^[0-9]+$/u.test(text) ? Number(text) : Number.NaN;
  if (!Number.isSafeInteger(ms) || ms < 100 || ms > 60_000)
    throw new Error(
      "--page-writes takes a whole number of milliseconds from 100 to 60000",
    );
  return ms;
}

const ORACLE_MODES: readonly OracleMode[] = Object.freeze([
  "digest",
  "full",
  "check",
]);

/** `--probes`'s value: a whole number of probes from 1 to 90. */
export function parseProbes(text: string): number {
  const count = /^[0-9]+$/u.test(text) ? Number(text) : Number.NaN;
  if (!Number.isSafeInteger(count) || count < 1 || count > 90)
    throw new Error("--probes takes a whole number of probes from 1 to 90");
  return count;
}

/** `--preparations`'s value: a whole number of preparations from 1 to 10. */
export function parsePreparations(text: string): number {
  const count = /^[0-9]+$/u.test(text) ? Number(text) : Number.NaN;
  if (!Number.isSafeInteger(count) || count < 1 || count > 10)
    throw new Error(
      "--preparations takes a whole number of preparations from 1 to 10",
    );
  return count;
}

/** `--plant-delay`'s value: a whole number of milliseconds from 1 to 10,000. */
export function parsePlantDelay(text: string): number {
  const ms = /^[0-9]+$/u.test(text) ? Number(text) : Number.NaN;
  if (!Number.isSafeInteger(ms) || ms < 1 || ms > 10_000)
    throw new Error(
      "--plant-delay takes a whole number of milliseconds from 1 to 10000",
    );
  return ms;
}

/** `--empty-pages`'s value: a whole number of sessions from 0 to 30. */
export function parseEmptyPages(text: string): number {
  const count = /^[0-9]+$/u.test(text) ? Number(text) : Number.NaN;
  if (!Number.isSafeInteger(count) || count > 30)
    throw new Error(
      "--empty-pages takes a whole number of sessions from 0 to 30",
    );
  return count;
}

/** `--judged`'s value: a whole number of samples from 1 to 90. */
export function parseJudged(text: string): number {
  const count = /^[0-9]+$/u.test(text) ? Number(text) : Number.NaN;
  if (!Number.isSafeInteger(count) || count < 1 || count > 90)
    throw new Error("--judged takes a whole number of samples from 1 to 90");
  return count;
}

/** `--background-clients`'s value: a whole number from 1 to 100,000. */
export function parseClientCount(text: string): number {
  const count = /^[0-9]+$/u.test(text) ? Number(text) : Number.NaN;
  if (!Number.isSafeInteger(count) || count < 1 || count > 100_000)
    throw new Error(
      "--background-clients takes a whole number from 1 to 100000",
    );
  return count;
}

/** `--load-rate`'s value: a whole number of transactions a second, 1 to 1,000. */
export function parseLoadRate(text: string): number {
  const rate = /^[0-9]+$/u.test(text) ? Number(text) : Number.NaN;
  if (!Number.isSafeInteger(rate) || rate < 1 || rate > 1_000)
    throw new Error(
      "--load-rate takes a whole number of transactions a second from 1 to 1000",
    );
  return rate;
}

/** `--bootstrap-probe`'s value: how many of a round's requests are narrow. */
export function parseBootstrapProbe(text: string): number {
  const narrow = /^[0-9]+$/u.test(text) ? Number(text) : Number.NaN;
  if (!Number.isSafeInteger(narrow) || narrow < 0 || narrow > 8)
    throw new Error("--bootstrap-probe takes a whole number from 0 to 8");
  return narrow;
}

/** `--tail`'s value: a whole number of transactions, 1 to 5,000,000. */
export function parseTail(text: string): number {
  const transactions = /^[0-9]+$/u.test(text) ? Number(text) : Number.NaN;
  if (
    !Number.isSafeInteger(transactions) ||
    transactions < 1 ||
    transactions > 5_000_000
  )
    throw new Error(
      "--tail takes a whole number of transactions from 1 to 5000000",
    );
  return transactions;
}

/** `--recut-tail-ratio`'s value: a decimal from 0 to 1,000, as calque takes. */
export function parseRecutTailRatio(text: string): number {
  const ratio = /^[0-9]+(\.[0-9]+)?$/u.test(text) ? Number(text) : Number.NaN;
  if (!Number.isFinite(ratio) || ratio > 1_000)
    throw new Error("--recut-tail-ratio takes a decimal from 0 to 1000");
  return ratio;
}

/** `--recut-keep-ratio`'s value: a decimal from 0 to 1,000, as calque takes. */
export function parseRecutKeepRatio(text: string): number {
  const ratio = /^[0-9]+(\.[0-9]+)?$/u.test(text) ? Number(text) : Number.NaN;
  if (!Number.isFinite(ratio) || ratio > 1_000)
    throw new Error("--recut-keep-ratio takes a decimal from 0 to 1000");
  return ratio;
}

/** `--between-visits`'s value: an even number of transactions, 2 to 100,000. */
export function parseBetweenVisits(text: string): number {
  const transactions = /^[0-9]+$/u.test(text) ? Number(text) : Number.NaN;
  if (
    !Number.isSafeInteger(transactions) ||
    transactions < 2 ||
    transactions > 100_000 ||
    transactions % 2 !== 0
  )
    throw new Error(
      "--between-visits takes an even number of transactions from 2 to 100000",
    );
  return transactions;
}

/** `--recut-min-interval`'s value: whole seconds, 0 to 86,400. */
export function parseRecutMinInterval(text: string): number {
  const seconds = /^[0-9]+$/u.test(text) ? Number(text) : Number.NaN;
  if (!Number.isSafeInteger(seconds) || seconds > 86_400)
    throw new Error("--recut-min-interval takes whole seconds from 0 to 86400");
  return seconds;
}

/** The arguments a run passes to `calque dev` beyond its own. */
export function devArguments(
  options: Pick<
    BenchOptions,
    | "recutTailRatio"
    | "recutMinIntervalSeconds"
    | "recutKeepRatio"
    | "storedRows"
    | "compactedCatchUp"
  >,
): string[] {
  return [
    ...(options.storedRows ? [] : ["--no-stored-rows"]),
    ...(options.compactedCatchUp ? [] : ["--no-compacted-catch-up"]),
    ...(options.recutTailRatio === undefined
      ? []
      : ["--recut-tail-ratio", String(options.recutTailRatio)]),
    ...(options.recutMinIntervalSeconds === undefined
      ? []
      : ["--recut-min-interval", String(options.recutMinIntervalSeconds)]),
    ...(options.recutKeepRatio === undefined
      ? []
      : ["--recut-keep-ratio", String(options.recutKeepRatio)]),
  ];
}

export function loadTransactionsPerSecond(options: BenchOptions): number {
  return options.loadRate ?? LOAD_TRANSACTIONS_PER_SECOND;
}

export interface BenchPlan {
  readonly preparations: number;
  readonly warmups: number;
  readonly cold: number;
  readonly traced: number;
  readonly probeWarmups: number;
  readonly probes: number;
  /** Blank-page sessions that measure the browser's memory without calque. */
  readonly emptyPages: number;
  /** Cold samples the realtime session takes under its writes. */
  readonly underLoad: number;
}

/**
 * A full run's sample counts, or `--smoke`'s. A realtime-only run keeps the
 * probes and prepares once. `judged` (`--judged`) sets a full run's judged
 * cold samples and probes, with one traced sample; `counts` (`--probes`,
 * `--empty-pages`, `--preparations`) then sets those counts.
 */
export function benchPlan(
  smoke: boolean,
  realtimeOnly = false,
  coldUnderLoad = false,
  judged: number | null = null,
  counts: {
    readonly probes?: number;
    readonly emptyPages?: number;
    readonly preparations?: number;
  } = {},
): BenchPlan {
  if (Object.values(counts).some((count) => count !== undefined))
    return {
      ...benchPlan(smoke, realtimeOnly, coldUnderLoad, judged),
      ...(counts.probes === undefined ? {} : { probes: counts.probes }),
      ...(counts.emptyPages === undefined
        ? {}
        : { emptyPages: counts.emptyPages }),
      ...(counts.preparations === undefined
        ? {}
        : { preparations: counts.preparations }),
    };
  if (judged !== null && !smoke)
    return {
      ...benchPlan(smoke, realtimeOnly, coldUnderLoad),
      ...(realtimeOnly ? {} : { cold: judged, traced: 1 }),
      probes: judged,
      ...(coldUnderLoad ? { underLoad: judged } : {}),
    };
  if (realtimeOnly)
    return {
      ...benchPlan(smoke),
      preparations: 1,
      warmups: 0,
      cold: 0,
      traced: 0,
      emptyPages: 0,
      underLoad: coldUnderLoad ? benchPlan(smoke).cold : 0,
    };
  return smoke
    ? {
        preparations: 1,
        warmups: 1,
        cold: 3,
        traced: 1,
        probeWarmups: 1,
        probes: 5,
        emptyPages: 1,
        underLoad: 0,
      }
    : {
        preparations: 3,
        warmups: 2,
        cold: 30,
        traced: 3,
        probeWarmups: 3,
        probes: 30,
        emptyPages: 5,
        underLoad: 0,
      };
}

/**
 * A sample record with the conditions it ran under as `conditions`: dataset,
 * network (`null` for `--network off`), whether its page carried a rendered
 * plan, and the edge or null. A key of its own, because a cold, warm-up or
 * traced sample's `network` is its request ledger.
 */
export function withConditions(
  options: Pick<BenchOptions, "dataset" | "network" | "edge"> &
    Partial<Pick<BenchOptions, "candidate" | "sameOrigin">>,
  record: object,
): object {
  return {
    ...record,
    conditions: {
      dataset: options.dataset,
      network: options.network,
      renderedPlan: rendersPlan(options),
      edge: edgeRecord(
        options.edge,
        options.candidate?.edgeEncode === true,
        options.sameOrigin === true,
      ),
    },
  };
}

export interface ShapingWitness {
  /** The emulated latency, or null under `--network off`. */
  readonly latencyMs: number | null;
  /** Each fetch, from the call to its body's last byte, in the page. */
  readonly fetchMs: readonly number[];
  readonly fastestMs: number | null;
  /**
   * Whether the probes ran shaped, or null where the witness does not apply:
   * nothing was emulated, or the emulated latency is 0 ms, which no fetch
   * can fall short of.
   */
  readonly shaped: boolean | null;
}

/** The same witness under the kernel shaper, against `shapedFloorMs`. */
export interface KernelShapingWitness {
  readonly rttMs: number;
  readonly floorMs: number;
  readonly fetchMs: readonly number[];
  readonly fastestMs: number | null;
  /** Null where the RTT leaves no floor above dummynet's clock. */
  readonly shaped: boolean | null;
}

/** The floor every new request pays, or null where there is none to reach. */
export function shapingFloorMs(
  network: BenchOptions["network"],
): number | null {
  if (network === null) return null;
  const floorMs =
    "shaper" in network ? shapedFloorMs(network) : network.latencyMs;
  return floorMs > 0 ? floorMs : null;
}

/**
 * The emulated latency is a floor under every new request, so the fastest of
 * a few uncached fetches reaches it only while the conditions hold. A slow
 * host can only lengthen a fetch, so the error runs toward `shaped`. Under the
 * kernel shaper the floor is the RTT less dummynet's clock, since a request on
 * an open connection and its response each cross the link once.
 */
export function judgeShaping(
  network: BenchOptions["network"],
  fetchMs: readonly number[],
): ShapingWitness | KernelShapingWitness {
  const fastestMs = fetchMs.length === 0 ? null : Math.min(...fetchMs);
  const floorMs = shapingFloorMs(network);
  const shaped =
    floorMs === null ? null : fastestMs !== null && fastestMs >= floorMs;
  if (network !== null && "shaper" in network)
    return {
      rttMs: network.rttMs,
      floorMs: shapedFloorMs(network),
      fetchMs,
      fastestMs,
      shaped,
    };
  return { latencyMs: network?.latencyMs ?? null, fetchMs, fastestMs, shaped };
}

/** Why a witness that did not hold says the probes ran unshaped. */
export function unshapedFailure(
  shaping: ShapingWitness | KernelShapingWitness,
) {
  const fastest = `the fastest of ${String(shaping.fetchMs.length)} uncached fetches after them took ${shaping.fastestMs?.toFixed(1) ?? "?"} ms`;
  return "rttMs" in shaping
    ? `the probes ran unshaped: ${fastest}, under the floor of ${String(shaping.floorMs)} ms for the kernel shaper's ${String(shaping.rttMs)} ms RTT`
    : `the probes ran unshaped: ${fastest}, under the emulated ${String(shaping.latencyMs)} ms`;
}

/** The read-out's line for a shaping witness. */
export function shapingLine(
  shaping: ShapingWitness | KernelShapingWitness,
): string {
  if ("rttMs" in shaping)
    return shaping.shaped === null
      ? `network: the kernel shaper's ${String(shaping.rttMs)} ms RTT leaves no floor above dummynet's clock, so the shaping witness does not apply`
      : `network: the fastest of ${String(shaping.fetchMs.length)} uncached fetches after the probes took ${shaping.fastestMs?.toFixed(1) ?? "?"} ms, against a floor of ${String(shaping.floorMs)} ms under the kernel shaper's ${String(shaping.rttMs)} ms RTT`;
  if (shaping.shaped === null)
    return shaping.latencyMs === null
      ? "network: not emulated, so the shaping witness does not apply"
      : "network: 0 ms of emulated latency, so the shaping witness does not apply";
  return `network: the fastest of ${String(shaping.fetchMs.length)} uncached fetches after the probes took ${shaping.fastestMs?.toFixed(1) ?? "?"} ms, against ${String(shaping.latencyMs)} ms of emulated latency`;
}
