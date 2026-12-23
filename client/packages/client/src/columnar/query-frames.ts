import {
  canonicalQuerySpecification,
  type QueryExecutionOptions,
  type QuerySpecification,
  type QueryWindow,
} from "@calque/core";
import type {
  ColumnarMountState,
  FrameCompletion,
} from "@calque/worker/columnar";

import type { SyncError } from "../error.js";
import type { CellReaders } from "../facade/port.js";
import type { LiveQueryResource } from "../resource.js";
import type { Activation } from "./activation.js";
import { afterNextPaint } from "./after-next-paint.js";
import {
  LOADING,
  QuerySubscription,
  RELEASED_SUBSCRIPTIONS,
  type SubscriptionResult,
} from "./query-subscription.js";
import { queryError } from "./session-errors.js";

interface FrameHost {
  active(): Activation | undefined;
  ready(): Promise<Activation>;
  closed(): boolean;
  onFrame(changed: boolean): void;
}

interface ReplacementFrame {
  readonly members: readonly QuerySubscription[];
  readonly answer: FrameCompletion;
}

/** All resources painted together, including ones a render starts awaiting. */
export class QueryFrames {
  readonly #host: FrameHost;
  readonly #subscriptions = new Map<string, QuerySubscription>();
  /**
   * The most recently released subscriptions, oldest first, which `subscribe`
   * hands out again: a render React retries after the grace period gets its
   * rows back instead of suspending on a second read.
   */
  readonly #released = new Map<string, QuerySubscription>();
  #nextSubscriptionKey = 0;
  /**
   * Subscriptions with a read in flight, including one nobody listens to that
   * a caller awaits.
   */
  readonly #reading = new Set<QuerySubscription>();
  /** Whether `#frames` is running, and whether it should read once more. */
  #framing = false;
  #frameAgain = false;
  /**
   * A state every read the page listens to holds at, the newest known, or
   * `undefined` while they hold at none.
   */
  #shown: Readonly<Record<string, number>> | undefined;
  /** The state a read of the kept resources last failed at. */
  #keptFailed: ColumnarMountState | undefined;
  /**
   * Whether a read of the kept resources waits for the next paint, whether
   * one waits for the frames running now, and whether `#frames` should run
   * one.
   */
  #keeping = false;
  #keepAgain = false;
  #keepNow = false;
  /** The frame in the worker, withdrawn once none of its members is wanted. */
  #frame:
    | {
        readonly members: readonly QuerySubscription[];
        readonly controller: AbortController;
        joined?: QuerySubscription[];
      }
    | undefined;

  constructor(host: FrameHost) {
    this.#host = host;
  }

  close(closedError: SyncError): void {
    for (const subscription of this.#resident()) subscription.stopIdle();
    this.discard(closedError);
    this.#subscriptions.clear();
  }

  /** Clear all snapshots before the first observer can read a sibling. */
  discard(error?: SyncError): void {
    const resident = this.#resident();
    const snapshot = error
      ? Object.freeze({ status: "error" as const, error })
      : LOADING;
    for (const subscription of resident) subscription.replace(snapshot);
    this.#released.clear();
    for (const subscription of resident) subscription.notify();
  }

  /** Every subscription a query can still be served from. */
  #resident(): QuerySubscription[] {
    return [...this.#subscriptions.values(), ...this.#released.values()];
  }

  subscribe<Result extends SubscriptionResult>(
    specification: QuerySpecification,
    dependencies: readonly string[],
    options: QueryExecutionOptions,
    window: QueryWindow | undefined,
    readers: CellReaders,
  ): LiveQueryResource<Result> {
    // Each subscription keeps its canonical text, so subscribing again
    // canonicalizes one specification, not every live one. An invalid
    // specification throws here, before any rows.
    const canonical = canonicalQuerySpecification(specification);
    for (const candidate of this.#resident())
      if (
        candidate.options.maxRows === options.maxRows &&
        candidate.options.maxBytes === options.maxBytes &&
        candidate.window?.offset === window?.offset &&
        candidate.window?.count === window?.count &&
        candidate.canonical === canonical
      ) {
        this.#released.delete(candidate.key);
        this.#subscriptions.set(candidate.key, candidate);
        candidate.touch();
        return candidate as unknown as LiveQueryResource<Result>;
      }
    const key = `subscription-${this.#nextSubscriptionKey++}`;
    const subscription = new QuerySubscription<Result>(
      this,
      key,
      specification,
      canonical,
      dependencies,
      options,
      window,
      readers,
    );
    this.#subscriptions.set(key, subscription);
    return subscription;
  }

  /** No generation number is comparable across workers. */
  #forget(): void {
    for (const subscription of [...this.#resident(), ...this.#reading])
      subscription.forget();
    this.#released.clear();
    this.#shown = undefined;
    this.#keptFailed = undefined;
  }

  #wanted(): QuerySubscription[] {
    const members: QuerySubscription[] = [];
    for (const member of this.#subscriptions.values())
      if (member.wanted) members.push(member);
    // A render can unsubscribe while its caller still awaits the read.
    for (const member of this.#reading)
      if (member.wanted && !this.#subscriptions.has(member.key))
        members.push(member);
    return members;
  }

  /** Read the private worker without affecting the page or its pending reads. */
  async prepare(
    activation: Activation,
    signal: AbortSignal,
  ): Promise<ReplacementFrame> {
    const members = this.#wanted();
    const answer =
      members.length === 0
        ? { generations: activation.state.collectionGenerations, results: [] }
        : await activation.engine.frame(
            members.map((member) => member.member(true)),
            signal,
          );
    return { members, answer };
  }

  /** Retry if a listener or publication arrived during the private read. */
  install(
    activation: Activation,
    { members, answer }: ReplacementFrame,
  ): readonly QuerySubscription[] | undefined {
    if (
      ahead(activation.state.collectionGenerations, answer.generations) ||
      this.#wanted().some((member) => !members.includes(member))
    )
      return undefined;
    const prepared = members.map((member, index) => {
      const snapshot = member.prepare(answer.results[index] ?? null);
      if (!snapshot)
        throw new Error("replacement frame omitted a query result");
      return snapshot;
    });
    this.#forget();
    members.forEach((member, index) => {
      if (member.wanted) member.adopt(answer.generations, prepared[index]);
    });
    this.#show(answer.generations);
    this.#settleReads(activation.state.collectionGenerations);
    return members;
  }

  rerun(activation: Activation, everything = false): void {
    if (everything) this.#forget();
    for (const subscription of this.#subscriptions.values())
      if (
        subscription.listenerCount > 0 &&
        subscription.isStale(activation.state.collectionGenerations)
      )
        void subscription.run();
    // Where no read the page listens to moved, no frame follows, and the
    // page shows this state already.
    if (!this.#framing) this.#show(activation.state.collectionGenerations);
  }

  /** Reads `subscription` in the next frame, after the one in flight. */
  frame(subscription: QuerySubscription): void {
    if (!this.#subscriptions.has(subscription.key)) this.retain(subscription);
    this.#reading.add(subscription);
    this.#frameAgain = true;
    if (this.#framing) return;
    this.#framing = true;
    void this.#frames();
  }

  /**
   * Reads every stale subscription somebody wants in one frame, which the
   * worker answers at one state, and publishes them all on one turn: no
   * frame of the page holds two source states. Frames repeat until no read
   * is left behind the newest published state. Kept resources nobody listens
   * to are read between frames, never in one.
   */
  async #frames(): Promise<void> {
    try {
      while (this.#frameAgain || this.#keepNow)
        if (this.#frameAgain) {
          this.#frameAgain = false;
          await this.#readFrame();
        } else {
          this.#keepNow = false;
          await this.#readKept();
        }
    } finally {
      this.#framing = false;
    }
    // A change that came while the frames ran may have moved kept rows that
    // no read the page listens to depends on.
    const activation = this.#host.active();
    if (activation) this.#show(activation.state.collectionGenerations);
    if (this.#keepAgain) {
      this.#keepAgain = false;
      this.#keepUp();
    }
  }

  /** Starts keeping `subscription` current between the page's frames. */
  keep(subscription: QuerySubscription): void {
    if (this.#host.closed() || !subscription.kept) return;
    this.retain(subscription);
    this.#keepUp();
  }

  shows(subscription: QuerySubscription): boolean {
    return this.#shown !== undefined && subscription.holdsAt(this.#shown);
  }

  /**
   * Records the newer of `generations` and the state recorded before that
   * every read the page listens to still holds at, and re-reads kept
   * resources that fell behind.
   */
  #show(generations: Readonly<Record<string, number>>): void {
    const before = this.#shown;
    const still = before !== undefined && this.#pageAt(before);
    const shown =
      this.#pageAt(generations) && !(still && ahead(before, generations))
        ? generations
        : still
          ? before
          : undefined;
    this.#shown = shown;
    for (const subscription of this.#subscriptions.values())
      if (
        subscription.kept &&
        (subscription.isStale(generations) ||
          (shown !== undefined && subscription.isStale(shown)))
      )
        return this.#keepUp();
  }

  /** Whether every read the page listens to or awaits holds at `generations`. */
  #pageAt(generations: Readonly<Record<string, number>>): boolean {
    for (const subscription of this.#subscriptions.values())
      if (subscription.listenerCount > 0 && !subscription.holdsAt(generations))
        return false;
    for (const subscription of this.#reading)
      if (subscription.wanted && !subscription.holdsAt(generations))
        return false;
    return true;
  }

  /**
   * Reads the kept resources once the browser has painted and no frame is
   * running, so the read delays no frame that paints a change, including one
   * the paint's own render asks for.
   */
  #keepUp(): void {
    if (this.#keeping || this.#host.closed()) return;
    // A read that failed is tried again once the state moves.
    const failed = this.#keptFailed;
    if (failed !== undefined && this.#host.active()?.state === failed) return;
    this.#keeping = true;
    const read = (): void => {
      this.#keeping = false;
      if (this.#framing) {
        this.#keepAgain = true;
        return;
      }
      this.#keepNow = true;
      this.#framing = true;
      void this.#frames();
    };
    if (!afterNextPaint(read)) setTimeout(read, 0);
  }

  async #readKept(): Promise<void> {
    const activation = this.#host.active();
    if (!activation) return;
    const shown = this.#shown;
    const kept = [...this.#subscriptions.values()].filter(
      (subscription) =>
        subscription.kept &&
        (subscription.isStale(activation.state.collectionGenerations) ||
          (shown !== undefined && subscription.isStale(shown))),
    );
    if (kept.length === 0) return;
    const state = activation.state;
    let answer: FrameCompletion;
    try {
      answer = await activation.engine.frame(
        kept.map((subscription) => subscription.member(true)),
      );
      if (this.#host.active() !== activation) return;
    } catch {
      // A component that subscribes one of them reads it in a frame, which
      // reports the failure.
      this.#keptFailed = state;
      return;
    }
    kept.forEach((subscription, index) => {
      // One that gained a listener meanwhile waits for the page's frame.
      if (subscription.kept)
        subscription.adopt(
          answer.generations,
          subscription.prepare(answer.results[index] ?? null),
        );
    });
  }

  async #readFrame(): Promise<void> {
    let activation: Activation;
    try {
      activation = await this.#host.ready();
    } catch (error) {
      const reported = queryError(error);
      for (const subscription of this.#reading) subscription.fail(reported);
      this.#reading.clear();
      return;
    }
    if (this.#host.active() !== activation) {
      this.#frameAgain = true;
      return;
    }
    const members = this.#wanted();
    for (const subscription of this.#reading)
      if (!subscription.wanted) {
        subscription.drop();
        this.#reading.delete(subscription);
      }
    const published = activation.state.collectionGenerations;
    // A kept resource that gained a listener while its rows were not those
    // of the page's state is read again with the rest.
    const stale = new Set(
      members.filter(
        (subscription) =>
          subscription.isStale(published) || subscription.hidden,
      ),
    );
    if (stale.size === 0) {
      this.#show(published);
      this.#settleReads(published);
      return;
    }
    const controller = new AbortController();
    this.#frame = { members, controller };
    let answer: FrameCompletion;
    try {
      answer = await activation.engine.frame(
        members.map((subscription) =>
          subscription.member(stale.has(subscription)),
        ),
        controller.signal,
      );
      if (this.#host.active() !== activation) {
        this.#frameAgain = true;
        return;
      }
      // A returning listener can still show the previous frame. If the
      // answer would leave it behind, read both views together first.
      if (
        this.#frame.joined?.some(
          (subscription) =>
            subscription.listenerCount > 0 &&
            !subscription.holdsAt(answer.generations),
        )
      ) {
        this.#frameAgain = true;
        return;
      }
    } catch (error) {
      if (controller.signal.aborted || this.#host.active() !== activation) {
        this.#frameAgain = true;
        return;
      }
      const reported = queryError(error);
      for (const subscription of stale) {
        subscription.fail(reported);
        this.#reading.delete(subscription);
      }
      this.#settleReads(activation.state.collectionGenerations);
      return;
    } finally {
      this.#frame = undefined;
    }
    const changed: QuerySubscription[] = [];
    members.forEach((subscription, index) => {
      if (
        subscription.wanted &&
        subscription.adopt(
          answer.generations,
          subscription.prepare(answer.results[index] ?? null),
        )
      )
        changed.push(subscription);
    });
    this.#host.onFrame(changed.length > 0);
    this.#show(answer.generations);
    this.#settleReads(activation.state.collectionGenerations);
    for (const subscription of changed) subscription.notify();
  }

  /**
   * Settles every read the newest state has not moved past, drops the ones
   * nobody wants, and asks for another frame for the rest.
   */
  #settleReads(published: Readonly<Record<string, number>>): void {
    for (const subscription of this.#reading)
      if (!subscription.wanted) {
        subscription.drop();
        this.#reading.delete(subscription);
      } else if (subscription.settle(published))
        this.#reading.delete(subscription);
    if (this.#reading.size > 0) this.#frameAgain = true;
  }

  release(subscription: QuerySubscription): void {
    if (this.#subscriptions.get(subscription.key) === subscription) {
      this.#subscriptions.delete(subscription.key);
      this.#released.set(subscription.key, subscription);
      for (const [key, released] of this.#released) {
        if (this.#released.size <= RELEASED_SUBSCRIPTIONS) break;
        // A caller can still hold this resource across a reset, when the
        // new worker's generation numbers start over.
        released.forget();
        this.#released.delete(key);
      }
    }
    // Nobody is left to read the frame's rows, so the worker stops computing
    // them and gives back their share of the query pool.
    const frame = this.#frame;
    if (frame?.members.every((member) => !member.wanted))
      frame.controller.abort();
  }

  /**
   * Puts a released subscription back among the ones publications re-run,
   * and says whether its rows are older than the state last published.
   */
  retain(subscription: QuerySubscription): boolean {
    if (this.#host.closed()) return false;
    this.#released.delete(subscription.key);
    this.#subscriptions.set(subscription.key, subscription);
    const frame = this.#frame;
    if (
      frame &&
      subscription.listenerCount > 0 &&
      subscription.getSnapshot().status === "ready" &&
      !frame.members.includes(subscription)
    )
      (frame.joined ??= []).push(subscription);
    const activation = this.#host.active();
    return (
      activation !== undefined &&
      subscription.isStale(activation.state.collectionGenerations)
    );
  }
}
/** Whether `state` is past `than` in some collection. */
function ahead(
  state: Readonly<Record<string, number>>,
  than: Readonly<Record<string, number>>,
): boolean {
  return Object.entries(state).some(
    ([collection, generation]) => generation > (than[collection] ?? -1),
  );
}
