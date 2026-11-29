import { and, eq } from "@calque/client";
import { useLiveQuery, useLiveWindow } from "@calque/react";
import { useLayoutEffect, useRef, useState } from "react";
import { db } from "../client.js";
import { FilterBar, type LiveSyncBadge } from "./facets.js";
import type { Projects } from "./projects.js";
import { useElapsed, useReady } from "./ready.js";

export interface Filter {
  readonly level: string | undefined;
  readonly order: "newest" | "oldest";
  /** The `timeStamp` of the input that set this filter. */
  readonly since: number | undefined;
}

type Predicate = Parameters<ReturnType<typeof db.events.query>["where"]>[0];

/** The events `filter` selects, optionally ignoring its `level` condition. */
export function matching(filter: Filter, ignore?: "level") {
  const conditions: Predicate[] = [eq("is_sentinel", false)];
  if (filter.level !== undefined && ignore !== "level")
    conditions.push(eq("level", filter.level));
  return db.events.query().where(and(...conditions));
}

const ROW = 38;
/** Rows per block; the list reads the block in view and one on each side. */
const BLOCK = 64;
const TIME = new Intl.DateTimeFormat("en-GB", {
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
  hour12: false,
});

/** Strip the trailing structured benchmark fields so each row reads cleanly. */
function displayMessage(raw: string): string {
  const marker = raw.indexOf(" request_id=");
  return marker === -1 ? raw : raw.slice(0, marker);
}

export function Events({
  filter,
  projects,
  liveSync,
  onFilter,
}: {
  readonly filter: Filter;
  readonly projects: Projects | undefined;
  readonly liveSync: LiveSyncBadge | undefined;
  readonly onFilter: (filter: Filter) => void;
}) {
  const scroller = useRef<HTMLDivElement>(null);
  const [top, setTop] = useState(0);
  const [height, setHeight] = useState(342);
  useLayoutEffect(() => {
    const element = scroller.current;
    if (!element) return;
    setHeight(element.clientHeight || 342);
    const observer = new ResizeObserver(() =>
      setHeight(element.clientHeight || 342),
    );
    observer.observe(element);
    return () => observer.disconnect();
  }, []);

  const first = Math.floor(top / ROW);
  const offset = Math.max(0, (Math.floor(first / BLOCK) - 1) * BLOCK);
  const direction = filter.order === "newest" ? "desc" : "asc";
  const shown = useLiveWindow(
    matching(filter)
      .select("id", "level", "message", "occurred_at", "project_id")
      .orderBy("occurred_at", direction)
      .orderBy("id", direction),
    offset,
    3 * BLOCK,
  );
  const events = shown.status === "ready" ? shown.result : undefined;
  useReady("events", events !== undefined && projects !== undefined);

  const key = `${filter.level ?? "all"}|${filter.order}`;
  useLayoutEffect(() => {
    if (scroller.current) scroller.current.scrollTop = 0;
    setTop(0);
  }, [key]);
  const elapsed = useElapsed(
    key,
    filter.since,
    shown.status === "ready" && !shown.stale,
  );
  const arrivedAfter = useFirstNewestId();

  const total = events?.total ?? 0;
  const visibleRows = Math.max(1, Math.floor(height / ROW));
  const last = Math.min(total, first + visibleRows);
  const rows = [];
  for (let index = first; index < last; index += 1) {
    const event = events?.rows[index - events.offset];
    rows.push(
      event === undefined ? (
        <div key={index} className="event" style={{ top: index * ROW }}>
          <span className="placeholder" />
        </div>
      ) : (
        <div
          key={index}
          className="event"
          style={{ top: index * ROW }}
          data-level={event.level}
          data-arrived={
            arrivedAfter !== undefined && event.id > arrivedAfter
              ? ""
              : undefined
          }
        >
          <time dateTime={event.occurred_at}>
            {TIME.format(new Date(event.occurred_at))}
          </time>
          <span className="level">{event.level}</span>
          <span className="service">
            {projects?.slug.get(event.project_id)}
          </span>
          <span className="message">{displayMessage(event.message)}</span>
        </div>
      ),
    );
  }

  return (
    <>
      <FilterBar
        filter={filter}
        elapsed={elapsed}
        liveSync={liveSync}
        onFilter={onFilter}
      />
      <section
        className="events"
        data-region="events"
        data-total={total}
        aria-label="Events"
      >
        <div className="loading-stage" aria-live="polite">
          <div className="loading-title">
            Syncing 100,000 rows from PostgreSQL…
          </div>
          <div id="load-clock" className="loading-clock">
            0.00s
          </div>
          <div className="loading-bar" aria-hidden="true">
            <i />
          </div>
          <div className="loading-sub">
            Empty cache · 100 Mbit/s · 30 ms RTT
          </div>
        </div>
        <div
          ref={scroller}
          className="scroller"
          onScroll={(scroll) => setTop(scroll.currentTarget.scrollTop)}
        >
          <div className="rows" style={{ height: total * ROW }}>
            {rows}
          </div>
        </div>
      </section>
    </>
  );
}

const newestId = db.events.query().max("id");

/** The newest event id when the page first read the events. */
function useFirstNewestId(): bigint | undefined {
  const newest = useLiveQuery(newestId);
  const first = useRef<bigint | null | undefined>(undefined);
  if (first.current === undefined && newest.status === "ready")
    first.current = newest.result[0]?.id ?? null;
  return first.current ?? undefined;
}
