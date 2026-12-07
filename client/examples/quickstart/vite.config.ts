import { existsSync, readFileSync } from "node:fs";
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { defineConfig, type Plugin, type UserConfig } from "vite";

/**
 * Quickstart only. Serves the `grant.json` that the README's
 * `calque-grant mint` step wrote at `/grant.json`, read again on every request
 * so a grant minted after the old one expired is picked up without a restart.
 * In production the application's backend issues the grant.
 */
function quickstartGrant(grantFile: string): Plugin {
  return {
    name: "calque-quickstart-grant",
    configureServer(server) {
      server.middlewares.use("/grant.json", (_request, response) => {
        readFile(grantFile, "utf8").then(
          (grant) => {
            response.setHeader("content-type", "application/json");
            response.setHeader("cache-control", "no-store");
            response.end(grant);
          },
          () => {
            response.statusCode = 404;
            response.setHeader("content-type", "text/plain; charset=utf-8");
            response.end(
              `${grantFile} is missing; mint a grant with the README's calque-grant mint step`,
            );
          },
        );
      });
    },
  };
}

/**
 * Where the dev server forwards `/_calque/`: the composition's HTTPS edge, and
 * the root of the local CA its certificate comes from.
 */
export interface QuickstartEdge {
  readonly origin: string;
  readonly root?: string;
}

/**
 * The page's dev server, given where the README's `grant.json` is and, while
 * it serves, the edge it forwards Calque's requests to.
 */
export function quickstartConfig(
  grantFile: string,
  edge?: QuickstartEdge,
): UserConfig {
  return {
    root: fileURLToPath(new URL(".", import.meta.url)),
    plugins: [quickstartGrant(grantFile)],
    server: {
      // The origin the walk allows, and the one Calque's URLs name.
      host: "127.0.0.1",
      port: 5173,
      strictPort: true,
      // The page reaches Calque under its own origin, as a production page
      // does behind its application's edge: the dev server forwards
      // `/_calque/` to the composition's edge, prefix and Origin included.
      ...(edge === undefined
        ? {}
        : {
            proxy: {
              "/_calque/": {
                target: edge.origin,
                changeOrigin: true,
                ...(edge.root === undefined ? {} : { ca: edge.root }),
              },
            },
          }),
      // The repository root holds the grant's signing key beside grant.json,
      // so the dev server reads only this page, the workspace packages and
      // their dependencies, never the root itself.
      fs: {
        allow: [
          fileURLToPath(new URL(".", import.meta.url)),
          fileURLToPath(new URL("../../packages", import.meta.url)),
          fileURLToPath(new URL("../../../node_modules", import.meta.url)),
        ],
      },
    },
    // The engine worker is an ES module so its dynamic imports stay separate
    // chunks instead of being inlined into every mount.
    worker: { format: "es" },
  };
}

/**
 * The edge the self-host walk brings up, verified against the root the walk
 * takes out of its container into the repository root before the page
 * starts. Without that file the edge's certificate does not verify, and the
 * dev server logs the refusal for every request it forwards.
 */
function walkEdge(): QuickstartEdge {
  const rootFile = fileURLToPath(
    new URL("../../../caddy-root.crt", import.meta.url),
  );
  return {
    origin: "https://localhost:8443",
    ...(existsSync(rootFile) ? { root: readFileSync(rootFile, "utf8") } : {}),
  };
}

export default defineConfig(({ command }) =>
  quickstartConfig(
    fileURLToPath(new URL("../../../grant.json", import.meta.url)),
    command === "serve" ? walkEdge() : undefined,
  ),
);
