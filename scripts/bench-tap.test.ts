import assert from "node:assert/strict";
import { once } from "node:events";
import { connect, createServer, type Socket } from "node:net";
import test from "node:test";

import { hrtimeMs } from "./bench-host.ts";
import { MarkerScan, Tap } from "./bench-tap.ts";

const bytes = (text: string) => Buffer.from(text, "utf8");

test("a marker split across two reads is seen on the read that holds its last byte", () => {
  const scan = new MarkerScan();
  scan.watch(7, bytes("probe-row-7"));
  const first = scan.scan(Buffer.alloc(0), bytes("...frames probe-r"));
  assert.deepEqual(first.seen, []);
  const second = scan.scan(first.carry, bytes("ow-7 more frames"));
  assert.deepEqual(second.seen, [7]);
  assert.equal(scan.watching, false);
});

test("a marker is seen once, and the carry keeps no more than a marker less one byte", () => {
  const scan = new MarkerScan();
  scan.watch(1, bytes("abcd"));
  scan.watch(2, bytes("wxyz"));
  const read = scan.scan(Buffer.alloc(0), bytes("--abcd--abcd--wx"));
  assert.deepEqual(read.seen, [1]);
  assert.deepEqual(read.carry, bytes("-wx"));
  const next = scan.scan(read.carry, bytes("yz abcd"));
  assert.deepEqual(next.seen, [2]);
  assert.equal(next.carry.length, 0);
});

test("bytes read before a marker was watched never complete it", () => {
  const scan = new MarkerScan();
  scan.watch(1, bytes("abcdef"));
  const before = scan.scan(Buffer.alloc(0), bytes("xx abc"));
  assert.deepEqual(before.carry, bytes("x abc"));
  scan.watch(2, bytes("abc"));
  const after = scan.scan(before.carry, bytes("def"));
  assert.deepEqual(after.seen, [1]);
  assert.equal(scan.watching, true);
});

test("the tap forwards both ways unchanged and stamps the read that completes a marker", async () => {
  const requests: Buffer[] = [];
  let peer: Socket | null = null;
  const upstream = createServer((socket) => {
    peer = socket;
    socket.on("data", (chunk: Buffer) => requests.push(chunk));
  });
  upstream.listen(0, "127.0.0.1");
  await once(upstream, "listening");
  const address = upstream.address();
  assert.ok(address !== null && typeof address === "object");
  const tap = await Tap.start(address.port);
  try {
    const client = connect({ host: "127.0.0.1", port: tap.port });
    await once(client, "connect");
    const received: Buffer[] = [];
    client.on("data", (chunk: Buffer) => received.push(chunk));
    client.write("POST /v1/changes HTTP/1.1\r\n\r\n");
    while (peer === null || requests.length === 0)
      await new Promise((resolveSoon) => setTimeout(resolveSoon, 5));
    assert.equal(
      Buffer.concat(requests).toString(),
      "POST /v1/changes HTTP/1.1\r\n\r\n",
    );
    await tap.watch(3, bytes("the probe's message"));
    const writtenAt = hrtimeMs();
    (peer as Socket).write("a batch of the probe's message and more");
    while (Buffer.concat(received).length < 39)
      await new Promise((resolveSoon) => setTimeout(resolveSoon, 5));
    const receivedAt = hrtimeMs();
    assert.equal(
      Buffer.concat(received).toString(),
      "a batch of the probe's message and more",
    );
    while (tap.seen(3) === null)
      await new Promise((resolveSoon) => setTimeout(resolveSoon, 5));
    const seen = tap.seen(3) ?? Number.NaN;
    assert.ok(seen >= writtenAt && seen <= receivedAt, `${String(seen)}`);
    assert.equal(tap.seen(4), null);
    client.destroy();
  } finally {
    await tap.close();
    upstream.close();
  }
});
