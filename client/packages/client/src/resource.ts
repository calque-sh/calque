import type { SyncError } from "./error.js";

/**
 * What a live query currently publishes. `Result` is the typed row array the
 * generated facade the query was built from produces; there is no untyped
 * default, because there is no untyped query. A `loading` that is `cleared`
 * replaces rows the page may show no longer: their grant ended or was revoked,
 * or `reset()` was called.
 */
export type LiveQuerySnapshot<Result> =
  | { readonly status: "loading"; readonly cleared?: true }
  | { readonly status: "ready"; readonly result: Result }
  | { readonly status: "error"; readonly error: SyncError };

/**
 * A live query, in the shape React's `useSyncExternalStore` reads. While a
 * listener is subscribed, each publication that moves the query's collections
 * re-reads it. Once the last one leaves, publications skip it unless it is
 * kept. An idle resource returns `loading` when its rows no longer match
 * the page. Subscribing or awaiting `promise` then refreshes it.
 * `getServerSnapshot` is always `loading`, and `promise` settles when the
 * read in flight does, or at once when none is.
 */
export interface LiveQueryResource<Result> {
  readonly getSnapshot: () => LiveQuerySnapshot<Result>;
  readonly getServerSnapshot: () => LiveQuerySnapshot<Result>;
  readonly subscribe: (listener: () => void) => () => void;
  readonly promise: Promise<void>;
  /**
   * Keeps the rows current while no listener paints them, until the returned
   * function is called, so a component that subscribes later can draw them
   * on its first render. While nobody listens, they are read after the page
   * has painted the changes that moved them, never in the read that paints
   * those changes, and `getSnapshot` answers `loading` until they are those
   * of the state the page shows; a component that subscribes then reads them
   * in the page's next frame. On a resource somebody listens to, the keep
   * takes effect when the last listener leaves.
   */
  readonly keep: () => () => void;
}
