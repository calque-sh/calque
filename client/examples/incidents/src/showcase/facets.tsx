import { useLiveQuery } from "@calque/react";
import { matching, type Filter } from "./events.js";
import { useReady } from "./ready.js";

const PILLS = [
  { level: undefined, label: "All" },
  { level: "error", label: "Error" },
  { level: "fatal", label: "Fatal" },
  { level: "warning", label: "Warn" },
] as const;

export interface LiveSyncBadge {
  readonly added: number;
  readonly ms: number;
}

export function FilterBar({
  filter,
  elapsed,
  liveSync,
  onFilter,
}: {
  readonly filter: Filter;
  readonly elapsed: number | undefined;
  readonly liveSync: LiveSyncBadge | undefined;
  readonly onFilter: (filter: Filter) => void;
}) {
  const levels = useLiveQuery(
    matching(filter, "level").groupBy("level").count(),
  );
  useReady("levels", levels.status === "ready");

  const levelCount = (level: string) =>
    levels.status === "ready"
      ? (levels.result.find((group) => group.level === level)?.count ?? 0)
      : undefined;
  const allLevels =
    levels.status === "ready"
      ? levels.result.reduce((sum, group) => sum + group.count, 0)
      : undefined;

  const loadMsRaw = document.documentElement.dataset.loadMs;
  const loadLabel =
    loadMsRaw !== undefined
      ? `Cold load · ${(Number(loadMsRaw) / 1000).toFixed(2)}s`
      : "Syncing…";

  return (
    <nav className="controls" aria-label="Filter events by level">
      {PILLS.map(({ level, label }) => {
        const value = level === undefined ? allLevels : levelCount(level);
        return (
          <button
            key={level ?? "all"}
            type="button"
            className="pill"
            data-level={level ?? "all"}
            aria-pressed={filter.level === level}
            onClick={(input) =>
              onFilter({ ...filter, level, since: input.timeStamp })
            }
          >
            <span>{label}</span>
            <data value={value ?? ""}>
              {value === undefined ? "" : value.toLocaleString("en-US")}
            </data>
          </button>
        );
      })}

      {liveSync !== undefined ? (
        <span className="proof-chip live-sync" data-sync-ms={liveSync.ms}>
          +{liveSync.added} rows · {liveSync.ms} ms
        </span>
      ) : elapsed !== undefined ? (
        <span
          className="proof-chip elapsed"
          data-ms={Math.max(1, Math.round(elapsed))}
        >
          {Math.max(1, Math.round(elapsed))} ms · 0 API calls
        </span>
      ) : (
        <span
          id="load-chip"
          className={`proof-chip${loadMsRaw === undefined ? " idle" : ""}`}
        >
          {loadLabel}
        </span>
      )}
    </nav>
  );
}
