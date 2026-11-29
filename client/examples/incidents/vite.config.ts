import { calque } from "@calque/client/vite";
import react from "@vitejs/plugin-react";
import { defineConfig, type Plugin } from "vite";
import { requiredTables } from "./src/calque.start.generated.ts";

const PAGE_ENTRY = '<script type="module" src="/src/main.ts"></script>';
const entry = (path: string) => `<script type="module" src="${path}"></script>`;

/**
 * `vite build --mode harness` loads `src/harness.ts` in place of the page's
 * entry: it runs the page, then publishes what the benchmark and the
 * end-to-end test read. `--mode chart-control` loads
 * `src/chart-control-harness.ts`, which adds the events chart's segments.
 */
function harnessEntry(path: string): Plugin {
  return {
    name: "calque-harness-entry",
    transformIndexHtml: {
      order: "pre",
      handler(html) {
        if (!html.includes(PAGE_ENTRY))
          throw new Error("index.html does not load /src/main.ts");
        return html.replace(PAGE_ENTRY, entry(path));
      },
    },
  };
}

/**
 * `vite build --mode chart-control` gives the page `src/chart-control.tsx`'s
 * chart, which carries the Chart control, in place of `src/status-chart.tsx`'s.
 */
function chartControl(): Plugin {
  return {
    name: "calque-chart-control",
    enforce: "pre",
    resolveId(source, importer) {
      if (source === "./status-chart.js" && importer?.endsWith("/src/page.tsx"))
        return this.resolve("./chart-control.tsx", importer);
      return null;
    },
  };
}

export default defineConfig(({ mode }) => ({
  // `vite build --mode showcase` builds `showcase/index.html`, the console
  // the README's recording shows, beside the page `build:harness` wrote.
  ...(mode === "showcase"
    ? {
        build: {
          emptyOutDir: false,
          rolldownOptions: { input: "showcase/index.html" },
        },
      }
    : {}),
  plugins: [
    react(),
    calque({
      bootstrap: {
        requiredTables,
        // The 1M-row working set decodes to about 350 MB.
        memoryBudgetBytes: 2 * 1024 ** 3,
      },
      bindings: { out: "src/calque.generated.ts" },
    }),
    ...(mode === "harness" ? [harnessEntry("/src/harness.ts")] : []),
    ...(mode === "chart-control"
      ? [harnessEntry("/src/chart-control-harness.ts"), chartControl()]
      : []),
  ],
  // `@calque/react` is a linked workspace package with its own `react`
  // devDependency; two copies of React in one bundle break every hook.
  resolve: { dedupe: ["react", "react-dom"] },
}));
