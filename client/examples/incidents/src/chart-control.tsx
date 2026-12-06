import { useLiveQuery } from "@calque/react";
import { useEffect, useState } from "react";
import { db } from "./client.js";
import { StatusChart as IssueChart } from "./status-chart.js";

// The chart of `vite build --mode chart-control`: a Chart control above the
// page's chart that swaps it for the events' counts by level and project,
// which it keeps current from the first visit on, so choosing them draws them
// at once. Every other build draws `status-chart.tsx` alone.

type Grouping = "issues" | "events";

const LEVELS = ["debug", "info", "warning", "error", "fatal"] as const;
const PROJECT_COLORS = ["#c7d2cc", "#8fb3a3", "#4f8f78", "#e0a44a", "#c2413b"];
const WIDTH = 520;
const BAR_HEIGHT = 30;
const GAP = 14;
const LABEL_WIDTH = 108;
const PLOT_WIDTH = WIDTH - LABEL_WIDTH - 64;

const eventCounts = db.events.query().groupBy("level", "project_id").count();

export function StatusChart() {
  const [grouping, setGrouping] = useState<Grouping>("issues");
  useEffect(() => eventCounts.subscribe().keep(), []);
  return (
    <div className="chart-control">
      <label>
        Chart
        <select
          data-control="chart"
          value={grouping}
          onChange={(event) => setGrouping(event.target.value as Grouping)}
        >
          <option value="issues">Issues by status and priority</option>
          <option value="events">Events by level and project</option>
        </select>
      </label>
      {grouping === "issues" ? <IssueChart /> : <EventChart />}
    </div>
  );
}

function EventChart() {
  const counts = useLiveQuery(eventCounts);

  return (
    <section className="panel chart-panel" aria-label="Events by level">
      <div className="panel-heading">
        <h2>Events by level and project</h2>
      </div>
      {counts.status === "error" ? (
        <p className="error">{counts.error.message}</p>
      ) : counts.status === "loading" ? (
        <p className="muted">Grouping every event…</p>
      ) : (
        <EventBars counts={counts.result} />
      )}
    </section>
  );
}

function EventBars({
  counts,
}: {
  readonly counts: readonly {
    readonly level: string;
    readonly project_id: string;
    readonly count: number;
  }[];
}) {
  const bars = LEVELS.map((level) => {
    const segments = counts
      .filter((bucket) => bucket.level === level)
      .sort((a, b) => (a.project_id < b.project_id ? -1 : 1));
    const total = segments.reduce((sum, { count }) => sum + count, 0);
    return { level, segments, total };
  });
  const largest = Math.max(1, ...bars.map(({ total }) => total));
  const height = bars.length * (BAR_HEIGHT + GAP);

  return (
    <svg
      role="img"
      aria-label="Event count per level, stacked by project"
      width={WIDTH}
      height={height}
      viewBox={`0 0 ${WIDTH} ${height}`}
    >
      {bars.map(({ level, segments, total }, row) => {
        const y = row * (BAR_HEIGHT + GAP);
        let x = LABEL_WIDTH;
        return (
          <g key={level} data-level={level}>
            <text x={0} y={y + BAR_HEIGHT * 0.66} className="chart-label">
              {level}
            </text>
            {segments.map(({ project_id, count }, index) => {
              const width = (count / largest) * PLOT_WIDTH;
              const left = x;
              x += width;
              return (
                <rect
                  key={project_id}
                  x={left}
                  y={y}
                  width={Math.max(width, 0.5)}
                  height={BAR_HEIGHT}
                  fill={PROJECT_COLORS[index % PROJECT_COLORS.length]}
                  data-project={project_id}
                  data-count={count}
                />
              );
            })}
            <text x={x + 6} y={y + BAR_HEIGHT * 0.66} className="chart-count">
              {total.toLocaleString()}
            </text>
          </g>
        );
      })}
    </svg>
  );
}
