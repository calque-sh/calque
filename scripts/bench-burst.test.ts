import assert from "node:assert/strict";
import { test } from "node:test";

import { visitPlan } from "./bench-burst.ts";
import { parseBenchArguments } from "./bench-conditions.ts";

function rendered(plan: object): string {
  const element = JSON.stringify({
    clientInstanceId: "instance-1",
    plan: JSON.stringify(plan),
  }).replaceAll("<", "\\u003c");
  return `<script type="application/json" id="calque-plan">${element}</script>`;
}

const plan = {
  planId: "plan-1",
  source: {
    sourceEpoch: "epoch-1",
    publicationGeneration: 2,
    schemaGeneration: 3,
    authorizationGeneration: 4,
  },
  authorization: {
    scopeToken: "scope-1",
    scopeHash: `sha256:${"ab".repeat(32)}`,
  },
  artifacts: [
    {
      snapshotCursor: "cursor-v1:epoch-1/10",
      tables: ["table:b", "table:a"],
      selectedRepresentation: {
        downloadUrl: "https://edge.test/v1/artifact-objects/x",
      },
    },
  ],
  changeStream: {
    endpoint: "https://edge.test/v1/changes",
    throughCursorInclusive: "cursor-v1:epoch-1/20",
    maxBatchBytes: 16_777_216,
  },
};

test("a first visit reads its cut, its fence and its generation from the rendered plan", () => {
  const { clientInstanceId, plan: read } = visitPlan(rendered(plan));
  assert.equal(clientInstanceId, "instance-1");
  assert.equal(read.snapshotCursor, "cursor-v1:epoch-1/10");
  assert.equal(read.fence, "cursor-v1:epoch-1/20");
  assert.deepEqual(read.tableIds, ["table:a", "table:b"]);
  assert.equal(read.generation.authorizationGeneration, 4n);
  assert.deepEqual(
    [...read.generation.authorizationScopeHash],
    Array.from({ length: 32 }, () => 0xab),
  );
});

test("a first visit refuses a plan of more than one artifact", () => {
  assert.throws(
    () =>
      visitPlan(
        rendered({
          ...plan,
          artifacts: [plan.artifacts[0], plan.artifacts[0]],
        }),
      ),
    /reads one artifact; the plan names 2/u,
  );
});

test("--burst needs first visits under the load or a tail", () => {
  assert.equal(
    parseBenchArguments([
      "--realtime-only",
      "--cold-under-load",
      "--burst",
      "50",
    ]).burst,
    50,
  );
  assert.equal(
    parseBenchArguments(["--smoke", "--tail", "10000", "--burst", "50"]).burst,
    50,
  );
  assert.throws(
    () => parseBenchArguments(["--realtime-only", "--burst", "50"]),
    /needs --cold-under-load or --tail/u,
  );
});
