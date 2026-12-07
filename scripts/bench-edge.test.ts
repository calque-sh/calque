import assert from "node:assert/strict";
import { createHash, X509Certificate } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import {
  checkOrigin,
  hasOwnOrigin,
  parseBenchArguments,
} from "./bench-conditions.ts";
import {
  calquePath,
  edgeCaddyfile,
  edgePorts,
  edgeRecord,
  planEdge,
} from "./bench-edge.ts";

const PORTS = {
  page: 41001,
  calque: 41002,
  pageEdge: 45601,
  calqueEdge: 45602,
};

test("the edge offers HTTP/1.1 and HTTP/2 and forwards calque's own Host", () => {
  const caddyfile = edgeCaddyfile(PORTS, "/c/edge.crt", "/c/edge.key");
  assert.match(caddyfile, /^\t\tprotocols h1 h2$/m);
  assert.doesNotMatch(caddyfile, /h3/);
  assert.match(
    caddyfile,
    /^https:\/\/127\.0\.0\.1:45601 \{\n\ttls \/c\/edge\.crt \/c\/edge\.key\n\treverse_proxy 127\.0\.0\.1:41001\n\}$/m,
  );
  assert.match(
    caddyfile,
    /^https:\/\/127\.0\.0\.1:45602 \{\n\ttls \/c\/edge\.crt \/c\/edge\.key\n\treverse_proxy 127\.0\.0\.1:41002 \{\n\t\theader_up Host 127\.0\.0\.1:41002\n\t\}\n\}$/m,
  );
});

test("under --probe-split the edge reaches calque through the tap and still forwards calque's own Host", () => {
  const caddyfile = edgeCaddyfile(
    { ...PORTS, calqueTap: 41003 },
    "/c/edge.crt",
    "/c/edge.key",
  );
  assert.match(
    caddyfile,
    /^https:\/\/127\.0\.0\.1:45602 \{\n\ttls \/c\/edge\.crt \/c\/edge\.key\n\treverse_proxy 127\.0\.0\.1:41003 \{\n\t\theader_up Host 127\.0\.0\.1:41002\n\t\}\n\}$/m,
  );
  assert.match(caddyfile, /^\treverse_proxy 127\.0\.0\.1:41001$/m);
});

test("syncEncode puts encode on the sync site alone", () => {
  const caddyfile = edgeCaddyfile(
    { ...PORTS, syncEncode: true },
    "/c/edge.crt",
    "/c/edge.key",
  );
  assert.match(
    caddyfile,
    /^https:\/\/127\.0\.0\.1:45602 \{\n\ttls \/c\/edge\.crt \/c\/edge\.key\n\tencode\n\treverse_proxy 127\.0\.0\.1:41002 \{$/m,
  );
  assert.equal(caddyfile.match(/encode/g)?.length, 1);
  assert.doesNotMatch(
    edgeCaddyfile(PORTS, "/c/edge.crt", "/c/edge.key"),
    /encode/,
  );
});

test("by default the page's site sends /_calque/ to calque, prefix stripped, and the rest to the page", () => {
  const ports = { ...PORTS, calqueEdge: null, syncEncode: true };
  const caddyfile = edgeCaddyfile(ports, "/c/edge.crt", "/c/edge.key");
  assert.match(
    caddyfile,
    /^https:\/\/127\.0\.0\.1:45601 \{\n\ttls \/c\/edge\.crt \/c\/edge\.key\n\thandle_path \/_calque\/\* \{\n\t\tencode\n\t\treverse_proxy 127\.0\.0\.1:41002 \{\n\t\t\theader_up Host 127\.0\.0\.1:41002\n\t\t\}\n\t\}\n\thandle \{\n\t\treverse_proxy 127\.0\.0\.1:41001\n\t\}\n\}$/m,
  );
  assert.equal(caddyfile.match(/^https:/gm)?.length, 1);
  assert.match(
    edgeCaddyfile({ ...ports, calqueTap: 41003 }, "/c/edge.crt", "/c/edge.key"),
    /^\t\treverse_proxy 127\.0\.0\.1:41003 \{\n\t\t\theader_up Host 127\.0\.0\.1:41002$/m,
  );
});

test("by default calque's base URL is the page's origin at /_calque, on one shaped port", (t) => {
  const directory = mkdtempSync(join(tmpdir(), "calque-edge-"));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const plan = planEdge(directory, { ...PORTS, calqueEdge: null });
  assert.equal(plan.pageOrigin, "https://127.0.0.1:45601");
  assert.equal(plan.calqueBaseUrl, "https://127.0.0.1:45601/_calque");
  assert.deepEqual(edgePorts(plan), [45601]);
  assert.deepEqual(edgePorts(planEdge(directory, PORTS)), [45601, 45602]);
});

test("calque serves a plan's URL at its path less the same-origin prefix", () => {
  assert.equal(
    calquePath(
      new URL("https://127.0.0.1:45601/_calque/v1/artifact-objects/a?cap=b"),
    ),
    "/v1/artifact-objects/a",
  );
  assert.equal(
    calquePath(new URL("https://127.0.0.1:45602/v1/changes")),
    "/v1/changes",
  );
  assert.equal(
    calquePath(new URL("https://127.0.0.1:45601/_calquex/v1/changes")),
    "/_calquex/v1/changes",
  );
});

test("calque is under the page's origin wherever the edge runs, --own-origin needs the edge, and the edge record names it", () => {
  assert.equal(parseBenchArguments([]).sameOrigin, true);
  assert.equal(parseBenchArguments(["--own-origin"]).sameOrigin, undefined);
  assert.equal(parseBenchArguments(["--no-edge"]).sameOrigin, undefined);
  assert.throws(
    () => parseBenchArguments(["--own-origin", "--no-edge"]),
    /needs the edge/,
  );
  assert.throws(
    () => parseBenchArguments(["--own-origin", "--own-origin"]),
    /usage: pnpm bench/,
  );
  assert.throws(
    () => parseBenchArguments(["--same-origin"]),
    /usage: pnpm bench/,
  );
  const service = { module: "candidates/other.ts", service: true };
  assert.throws(
    () => checkOrigin({ ...parseBenchArguments([]), candidate: service }),
    /another sync server's run takes --own-origin/,
  );
  checkOrigin({ ...parseBenchArguments(["--own-origin"]), candidate: service });
  checkOrigin({
    ...parseBenchArguments([]),
    candidate: { module: "candidates/calque.ts", service: false },
  });
  assert.equal(hasOwnOrigin(parseBenchArguments([])), false);
  assert.equal(hasOwnOrigin(parseBenchArguments(["--own-origin"])), true);
  assert.equal(hasOwnOrigin(parseBenchArguments(["--no-edge"])), false);
  assert.equal(edgeRecord(true, false, true)?.sameOrigin, true);
  assert.equal(edgeRecord(true)?.sameOrigin, false);
});

test("--probe-split needs the edge and content-v1", () => {
  assert.equal(parseBenchArguments(["--probe-split"]).probeSplit, true);
  assert.equal(parseBenchArguments([]).probeSplit, undefined);
  assert.throws(
    () => parseBenchArguments(["--probe-split", "--no-edge"]),
    /needs the edge and content-v1/,
  );
  assert.throws(
    () => parseBenchArguments(["--probe-split", "--dataset", "v1"]),
    /needs the edge and content-v1/,
  );
  assert.throws(
    () => parseBenchArguments(["--probe-split", "--probe-split"]),
    /usage: pnpm bench/,
  );
});

test("the edge's certificate names 127.0.0.1 and Chrome trusts its key alone", (t) => {
  const directory = mkdtempSync(join(tmpdir(), "calque-edge-"));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const plan = planEdge(directory, PORTS);
  const certificate = new X509Certificate(
    readFileSync(join(directory, "edge.crt")),
  );
  assert.equal(certificate.subjectAltName, "IP Address:127.0.0.1");
  const spki = createHash("sha256")
    .update(certificate.publicKey.export({ type: "spki", format: "der" }))
    .digest("base64");
  assert.deepEqual(plan.chromeArgs, [
    `--ignore-certificate-errors-spki-list=${spki}`,
  ]);
  assert.equal(plan.pageOrigin, "https://127.0.0.1:45601");
  assert.equal(plan.calqueBaseUrl, "https://127.0.0.1:45602");
  assert.equal(plan.environment.XDG_DATA_HOME, join(directory, "data"));
  assert.equal(plan.environment.XDG_CONFIG_HOME, join(directory, "config"));
  assert.equal(
    readFileSync(plan.caddyfile, "utf8"),
    edgeCaddyfile(
      PORTS,
      join(directory, "edge.crt"),
      join(directory, "edge.key"),
    ),
  );
});

test("every run has the edge unless --no-edge, given once, leaves it out", () => {
  assert.equal(parseBenchArguments([]).edge, true);
  assert.equal(parseBenchArguments(["--", "--no-edge"]).edge, false);
  assert.throws(
    () => parseBenchArguments(["--no-edge", "--no-edge"]),
    /usage: pnpm bench/,
  );
  assert.throws(
    () => parseBenchArguments(["--edge", "bin/caddy"]),
    /usage: pnpm bench/,
  );
});
