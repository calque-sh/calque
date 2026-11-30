import assert from "node:assert/strict";
import { createHash, X509Certificate } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { parseBenchArguments } from "./bench-conditions.ts";
import { edgeCaddyfile, planEdge } from "./bench-edge.ts";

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
