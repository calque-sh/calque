import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer as createHttpServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { createServer, mergeConfig, type ViteDevServer } from "vite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";

import { quickstartConfig } from "./vite.config.js";

const repositoryRoot = fileURLToPath(new URL("../../../", import.meta.url));

describe("the quickstart dev server", () => {
  let directory = "";
  let server: ViteDevServer | undefined;
  let base = "";
  // Stands in for the composition's edge, recording what reached it.
  let edge: Server | undefined;
  const forwarded: {
    url: string | undefined;
    host: string | undefined;
    origin: string | undefined;
  }[] = [];

  beforeAll(async () => {
    directory = await mkdtemp(join(tmpdir(), "calque-quickstart-"));
    edge = createHttpServer((request, response) => {
      forwarded.push({
        url: request.url,
        host: request.headers.host,
        origin: request.headers.origin,
      });
      response.setHeader("content-type", "application/json");
      response.end("{}");
    });
    await new Promise<void>((listening) =>
      edge?.listen(0, "127.0.0.1", listening),
    );
    const edgePort = (edge.address() as AddressInfo).port;
    server = await createServer(
      mergeConfig(
        quickstartConfig(join(directory, "grant.json"), {
          origin: `http://127.0.0.1:${String(edgePort)}`,
        }),
        {
          configFile: false,
          cacheDir: join(directory, "vite"),
          logLevel: "silent",
          server: { port: 0, strictPort: false },
        },
      ),
    );
    await server.listen();
    const url = server.resolvedUrls?.local[0];
    if (!url) throw new Error("the dev server reported no local URL");
    base = url;
  }, 30_000);

  afterAll(async () => {
    await server?.close();
    await new Promise((closed) => edge?.close(closed));
    await rm(directory, {
      recursive: true,
      force: true,
      maxRetries: 5,
      retryDelay: 100,
    });
  });

  it("serves grant.json as it is on disk at each request", async () => {
    const missing = await fetch(new URL("grant.json", base));
    expect(missing.status).toBe(404);
    expect(await missing.text()).toContain("calque-grant mint");

    for (const token of ["first", "second"]) {
      await writeFile(join(directory, "grant.json"), JSON.stringify({ token }));
      const response = await fetch(new URL("grant.json", base));
      expect(response.status).toBe(200);
      expect(response.headers.get("cache-control")).toBe("no-store");
      expect(await response.json()).toEqual({ token });
    }
  });

  it("forwards /_calque/ to the edge with its prefix and the page's Origin", async () => {
    const pageOrigin = new URL(base).origin;
    const response = await fetch(new URL("_calque/v1/bootstrap?x=1", base), {
      method: "POST",
      headers: { origin: pageOrigin },
    });
    expect(response.status).toBe(200);
    expect(forwarded).toEqual([
      {
        url: "/_calque/v1/bootstrap?x=1",
        host: new URL(
          `http://127.0.0.1:${String((edge?.address() as AddressInfo).port)}`,
        ).host,
        origin: pageOrigin,
      },
    ]);
  });

  it("refuses files from the repository root, where the signing key sits", async () => {
    const response = await fetch(
      new URL(`@fs${join(repositoryRoot, "package.json")}`, base),
    );
    expect(response.status).toBe(403);
  });

  it("serves the page and the client package it imports", async () => {
    const page = await fetch(new URL("main.ts", base));
    expect(page.status).toBe(200);
    const client = /from "([^"]*\/client\/packages\/client\/[^"]*)"/u.exec(
      await page.text(),
    )?.[1];
    expect(client).toBeDefined();
    const entry = await fetch(new URL(client ?? "", base));
    expect(entry.status).toBe(200);
  }, 30_000);
});
