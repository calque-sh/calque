import "./harness.js";

// The entry of `vite build --mode chart-control`: the harness, plus the
// segments of the events chart on `globalThis.__incidents.eventChart` while
// the Chart control shows it, and null otherwise.

function readEventChart() {
  const segments = document.querySelectorAll(
    "section.chart-panel g[data-level] rect[data-count]",
  );
  if (segments.length === 0) return null;
  return [...segments].map((segment) => ({
    level: segment.parentElement?.getAttribute("data-level") ?? "",
    project: segment.getAttribute("data-project") ?? "",
    count: Number(segment.getAttribute("data-count")),
  }));
}

Object.defineProperty(globalThis.__incidents, "eventChart", {
  get: readEventChart,
  enumerable: true,
});
