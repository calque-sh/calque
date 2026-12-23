import { readFileSync } from "node:fs";

import { create } from "@bufbuild/protobuf";
import { WORKSPACE_CONTRACT } from "../../core/src/artifact.fixture.js";
import {
  BatchFramesDigest,
  change,
  changeFrameBodySha256,
  encodeFrame,
} from "@calque/protocol";

import type { ColumnarChangeContract } from "./columnar-change.js";

const text = new TextEncoder();

const hex = (value: string): Uint8Array =>
  Uint8Array.from(value.match(/.{2}/gu) ?? [], (pair) =>
    Number.parseInt(pair, 16),
  );

/**
 * The Rust-origin vector of a fenced batch that carries a revocation barrier,
 * and a contract that verifies it. The vector's only operation is a truncate
 * of `public.tasks`, so the collection behind that table only has to exist
 * and be fully bound; `users` stands in for it.
 */
export const REVOCATION_BARRIER = {
  contract: {
    planId: "plan-1",
    generation: {
      sourceEpoch: "epoch-1",
      publicationGeneration: 2n,
      schemaGeneration: 3n,
      authorizationGeneration: 4n,
      authorizationScopeHash: new Uint8Array(32).fill(5),
    },
    tables: WORKSPACE_CONTRACT.tables
      .filter(({ name }) => name === "users")
      .map(({ name, columns }) => ({
        tableId: "public.tasks",
        collection: name,
        columns: columns.map((column, ordinal) => ({
          columnId: ordinal + 1,
          name: column.name,
        })),
        primaryKey: [columns.findIndex((column) => column.name === "id") + 1],
      })),
    // The public half of the fixed pair the fixture generators sign with.
    revocationBarrierKey: {
      keyId: "revocation-key-1",
      publicKey: hex(
        "03a107bff3ce10be1d70dd18e74bc09967e4d6309ba50d5f1ddc8664125531b8",
      ),
    },
  } satisfies ColumnarChangeContract,
  fence: {
    cursor: text.encode("cursor-h"),
    tableStarts: [
      { tableId: "public.tasks", snapshotCursor: text.encode("cursor-p") },
    ],
  },
  batch: () =>
    hex(
      readFileSync(
        new URL(
          "../../../../spec/fixtures/protocol-v1/rust/revocation-barrier.frame.hex",
          import.meta.url,
        ),
        "utf8",
      ).trim(),
    ),
};

/**
 * One framed change response for `contract`: a single transaction from
 * `from` through `through` carrying `operations`, in a batch acknowledging
 * `mutationIds`. With no operations the batch carries no transaction.
 */
export async function changeBatch(
  contract: ColumnarChangeContract,
  from: string,
  through: string,
  operations: readonly change.Operation[],
  mutationIds: readonly string[],
  fenced = false,
): Promise<Uint8Array> {
  const cursor = (token: string) =>
    create(change.CursorSchema, { token: text.encode(token) });
  const tableIds = [
    ...contract.tables.map((table) => table.tableId),
    ...(contract.ignoredTableIds ?? []),
  ].sort();
  const frames = [
    create(change.ChangeStreamFrameSchema, {
      protocolVersion: 1,
      body: {
        case: "batchStart",
        value: create(change.BatchStartSchema, {
          generation: create(
            change.SourceGenerationSchema,
            contract.generation,
          ),
          fromCursorExclusive: cursor(from),
          ...(fenced ? { requestedFence: cursor(through) } : {}),
          tableIds,
          serverTimeUnixMicros: 1n,
          planId: contract.planId,
          tableStarts: tableIds.map((tableId) => ({
            tableId,
            ...(fenced ? { shardSnapshotCursor: cursor(from) } : {}),
          })),
          streamId: text.encode(`stream-${contract.planId}`),
        }),
      },
    }),
  ];
  if (operations.length > 0)
    frames.push(
      create(change.ChangeStreamFrameSchema, {
        protocolVersion: 1,
        body: {
          case: "transactionFragment",
          value: create(change.TransactionFragmentSchema, {
            transactionId: text.encode(through),
            transactionCursor: cursor(through),
            fragmentIndex: 0,
            firstFragment: true,
            finalFragment: true,
            postgresXid: 100n,
            beginLsn: "0/10",
            commitLsn: "0/20",
            commitTimeUnixMicros: 2n,
            operations: [...operations],
          }),
        },
      }),
    );
  const digest = new BatchFramesDigest();
  for (const frame of frames) {
    frame.bodySha256 = await changeFrameBodySha256(frame);
    digest.push(frame.bodySha256);
  }
  const end = create(change.ChangeStreamFrameSchema, {
    protocolVersion: 1,
    body: {
      case: "batchEnd",
      value: create(change.BatchEndSchema, {
        throughCursorInclusive: cursor(through),
        reachedRequestedFence: fenced,
        currentlyUpToDate: true,
        relevantTransactionCount: operations.length > 0 ? 1n : 0n,
        relevantOperationCount: BigInt(operations.length),
        serverTimeUnixMicros: 3n,
        acknowledgedMutationIds: [...mutationIds],
        frameCount: BigInt(digest.frames),
        framesSha256: await digest.finish(),
      }),
    },
  });
  end.bodySha256 = await changeFrameBodySha256(end);
  frames.push(end);
  const encoded = frames.map((frame) =>
    encodeFrame(change.ChangeStreamFrameSchema, frame),
  );
  const bytes = new Uint8Array(
    encoded.reduce((sum, part) => sum + part.byteLength, 0),
  );
  let offset = 0;
  for (const part of encoded) {
    bytes.set(part, offset);
    offset += part.byteLength;
  }
  return bytes;
}
