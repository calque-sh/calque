import { Buffer } from "node:buffer";
import { createHash, createPublicKey, verify } from "node:crypto";
import { describe, expect, it } from "vitest";

import { GrantRefused } from "./claims.js";
import { loadSigningKey } from "./key.js";
import {
  FENCE_ORDER_SIGNING_DOMAIN,
  MAX_FENCE_ORDER_LIFETIME_SECONDS,
  MAX_SUBJECT_REVOCATION_LIFETIME_SECONDS,
  mintFenceOrder,
  mintSubjectRevocation,
  REVOCATION_BARRIER_SIGNING_DOMAIN,
  signRevocationBarrier,
  SUBJECT_REVOCATION_SIGNING_DOMAIN,
  type FenceOrderClaims,
  type RevocationBarrierDraft,
} from "./revocation.js";
import {
  fenceText,
  fenceVector,
  revocationVector,
  KEY_FILE,
  KEY_ID,
  vector,
} from "./test-vectors.js";

const key = loadSigningKey(vector(KEY_FILE));
const publicKey = createPublicKey(key);

const order: FenceOrderClaims = {
  keyId: KEY_ID,
  audience: "calque.vectors.test",
  revokedGeneration: 9,
  effectiveGeneration: 10,
  issuedAtUnixSeconds: 1_800_000_000,
  expiresAtUnixSeconds: 1_800_000_300,
};
const draft = JSON.parse(
  fenceText("barrier.draft.json"),
) as RevocationBarrierDraft;

function refuses(sign: () => unknown, reason: RegExp): void {
  let thrown: unknown;
  try {
    sign();
  } catch (error) {
    thrown = error;
  }
  expect(thrown).toBeInstanceOf(GrantRefused);
  expect((thrown as GrantRefused).message).toMatch(reason);
}

describe("the frozen authorization fence v1 vectors", () => {
  it("are the files the manifest lists", () => {
    const manifest = JSON.parse(fenceText("manifest.json")) as {
      wire: { producers: readonly string[]; signing_domains: string[] };
      fixtures: readonly { file: string; bytes: number; sha256: string }[];
    };
    expect(manifest.wire.producers).toEqual(["rust", "node"]);
    expect(manifest.wire.signing_domains).toEqual(
      [FENCE_ORDER_SIGNING_DOMAIN, REVOCATION_BARRIER_SIGNING_DOMAIN].map(
        (domain) => domain.replace("\0", "\\0"),
      ),
    );
    for (const { file, bytes, sha256 } of manifest.fixtures) {
      expect(fenceVector(file).length, file).toBe(bytes);
      expect(
        createHash("sha256").update(fenceVector(file)).digest("hex"),
        file,
      ).toBe(sha256);
    }
  });

  it("are the order and the barrier this package signs, byte for byte", () => {
    const token = mintFenceOrder(order, key);
    expect(token).toBe(fenceText("fence-order.token"));
    expect(Buffer.from(token.split(".")[0] ?? "", "base64url")).toEqual(
      fenceVector("fence-order.payload.json"),
    );
    expect(JSON.stringify(signRevocationBarrier(draft, KEY_ID, key))).toBe(
      fenceText("barrier.signed.json"),
    );
  });
});

describe("mintFenceOrder", () => {
  it("signs under its own domain, never a grant's or a tenant order's", () => {
    const [payload, signature] = mintFenceOrder(order, key)
      .split(".")
      .map((half) => Buffer.from(half, "base64url"));
    const under = (domain: string): boolean =>
      verify(
        null,
        Buffer.concat([Buffer.from(domain, "utf8"), payload as Buffer]),
        publicKey,
        signature as Buffer,
      );
    expect(under("calque.authorization-fence.v1\0")).toBe(true);
    expect(under("calque.dataset-grant.v1\0")).toBe(false);
    expect(under("calque.tenant-order.v1\0")).toBe(false);
    expect(under("")).toBe(false);
  });

  it("is valid for 1 to 300 seconds", () => {
    expect(MAX_FENCE_ORDER_LIFETIME_SECONDS).toBe(300);
    mintFenceOrder({ ...order, expiresAtUnixSeconds: 1_800_000_001 }, key);
    for (const expires of [1_800_000_301, 1_800_000_000, 1_799_999_999])
      refuses(
        () => mintFenceOrder({ ...order, expiresAtUnixSeconds: expires }, key),
        /valid for 1 to 300 s/u,
      );
  });

  it("refuses an order that does not advance the generation", () => {
    for (const effectiveGeneration of [9, 8, 0])
      refuses(
        () => mintFenceOrder({ ...order, effectiveGeneration }, key),
        /effectiveGeneration must be later/u,
      );
    mintFenceOrder({ ...order, effectiveGeneration: 11 }, key);
  });

  it("refuses claims Calque's verifier would", () => {
    refuses(
      () => mintFenceOrder({ ...order, keyId: "a.b" }, key),
      /other than "\."/u,
    );
    refuses(
      () => mintFenceOrder({ ...order, audience: "" }, key),
      /audience must be/u,
    );
    for (const generation of [1.5, -1, 2 ** 53, "9"])
      refuses(
        () =>
          mintFenceOrder(
            { ...order, revokedGeneration: generation as number },
            key,
          ),
        /revokedGeneration must be a whole number/u,
      );
    refuses(
      () =>
        mintFenceOrder({ ...order, tenant: 4 } as unknown as typeof order, key),
      /tenant is not a fence order claim/u,
    );
  });

  it("refuses a public key", () => {
    expect(() => mintFenceOrder(order, publicKey)).toThrow(/private key/u);
    expect(() => signRevocationBarrier(draft, KEY_ID, publicKey)).toThrow(
      /private key/u,
    );
  });
});

describe("signRevocationBarrier", () => {
  it("signs the v2 preimage of spec/protocol-notes.md, every field in it", () => {
    const signed = signRevocationBarrier(draft, KEY_ID, key);
    const prefixed = (field: Buffer): Buffer => {
      const length = Buffer.alloc(4);
      length.writeUInt32BE(field.length);
      return Buffer.concat([length, field]);
    };
    const u64 = (value: number): Buffer => {
      const bytes = Buffer.alloc(8);
      bytes.writeBigUInt64BE(BigInt(value));
      return bytes;
    };
    const preimage = Buffer.concat([
      Buffer.from("calque.change.revocation-barrier.v2\0", "utf8"),
      prefixed(Buffer.from(draft.barrierId, "utf8")),
      prefixed(Buffer.from(KEY_ID, "utf8")),
      prefixed(Buffer.from(draft.barrierCursor, "utf8")),
      prefixed(Buffer.from(draft.revokedAuthorizationScopeHash, "hex")),
      u64(draft.revokedAuthorizationGeneration),
      u64(draft.effectiveAuthorizationGeneration),
      u64(draft.issuedAtUnixMicros),
    ]);
    expect(
      verify(
        null,
        preimage,
        publicKey,
        Buffer.from(signed.signature, "base64url"),
      ),
    ).toBe(true);

    const signatures = new Set(
      [
        draft,
        { ...draft, barrierId: "barrier-other" },
        { ...draft, barrierCursor: "another" },
        { ...draft, revokedAuthorizationGeneration: 8 },
        { ...draft, effectiveAuthorizationGeneration: 11 },
        { ...draft, revokedAuthorizationScopeHash: "f".repeat(64) },
        { ...draft, issuedAtUnixMicros: draft.issuedAtUnixMicros + 1 },
      ].map((each) => signRevocationBarrier(each, KEY_ID, key).signature),
    );
    signatures.add(signRevocationBarrier(draft, "other-key", key).signature);
    expect(signatures.size).toBe(8);
  });

  it("signs a barrier id and a cursor of the longest length", () => {
    const longest = {
      ...draft,
      barrierId: "a".repeat(128),
      barrierCursor: "c".repeat(2_048),
    };
    expect(signRevocationBarrier(longest, KEY_ID, key).barrierId).toBe(
      longest.barrierId,
    );
  });

  it("refuses a draft no page would accept", () => {
    const cases: [Partial<RevocationBarrierDraft>, RegExp][] = [
      [{ barrierId: "" }, /barrierId must be 1 to 128 bytes/u],
      [{ barrierId: "a".repeat(129) }, /barrierId must be 1 to 128 bytes/u],
      [{ barrierCursor: "" }, /barrierCursor must be 1 to 2048 bytes/u],
      [
        { barrierCursor: "c".repeat(2_049) },
        /barrierCursor must be 1 to 2048 bytes/u,
      ],
      [{ barrierCursor: "\ud800" }, /barrierCursor must be a string/u],
      [
        { revokedAuthorizationScopeHash: "0".repeat(63) },
        /64 lowercase hex digits/u,
      ],
      [
        { revokedAuthorizationScopeHash: "F".repeat(64) },
        /64 lowercase hex digits/u,
      ],
      [{ revokedAuthorizationGeneration: 0 }, /greater than zero/u],
      [{ effectiveAuthorizationGeneration: 9 }, /must be later/u],
      [{ issuedAtUnixMicros: 0 }, /greater than zero/u],
      [{ issuedAtUnixMicros: 2 ** 53 }, /issuedAtUnixMicros must be a whole/u],
    ];
    for (const [edit, reason] of cases)
      refuses(
        () => signRevocationBarrier({ ...draft, ...edit }, KEY_ID, key),
        reason,
      );
    refuses(
      () =>
        signRevocationBarrier(
          {} as unknown as RevocationBarrierDraft,
          KEY_ID,
          key,
        ),
      /barrierId must be a string/u,
    );
    refuses(() => signRevocationBarrier(draft, "a.b", key), /other than "\."/u);
  });
});

describe("mintSubjectRevocation", () => {
  const revocation = {
    keyId: KEY_ID,
    audience: "calque.vectors.test",
    subject: "Zoë/7",
    issuedAtUnixSeconds: 1_800_000_000,
    expiresAtUnixSeconds: 1_800_000_300,
  };

  it("signs the frozen v1 vector, byte for byte", () => {
    const manifest = JSON.parse(
      revocationVector("manifest.json").toString("utf8"),
    ) as {
      wire: { signing_domains: string[] };
      fixtures: readonly { file: string; bytes: number; sha256: string }[];
    };
    expect(manifest.wire.signing_domains).toEqual([
      SUBJECT_REVOCATION_SIGNING_DOMAIN.replace("\0", "\\0"),
    ]);
    for (const { file, bytes, sha256 } of manifest.fixtures) {
      expect(revocationVector(file).length, file).toBe(bytes);
      expect(
        createHash("sha256").update(revocationVector(file)).digest("hex"),
        file,
      ).toBe(sha256);
    }
    const token = mintSubjectRevocation(revocation, key);
    expect(token).toBe(revocationVector("order.token").toString("utf8"));
    expect(Buffer.from(token.split(".")[0] ?? "", "base64url")).toEqual(
      revocationVector("order.payload.json"),
    );
  });

  it("is valid for 1 to 300 seconds", () => {
    expect(MAX_SUBJECT_REVOCATION_LIFETIME_SECONDS).toBe(300);
    mintSubjectRevocation(
      { ...revocation, expiresAtUnixSeconds: 1_800_000_001 },
      key,
    );
    for (const expires of [1_800_000_301, 1_800_000_000])
      refuses(
        () =>
          mintSubjectRevocation(
            { ...revocation, expiresAtUnixSeconds: expires },
            key,
          ),
        /valid for 1 to 300 s/u,
      );
  });

  it("refuses claims Calque's verifier would", () => {
    for (const subject of ["", "a\nb", "x".repeat(513)])
      refuses(
        () => mintSubjectRevocation({ ...revocation, subject }, key),
        /subject must be/u,
      );
    refuses(
      () =>
        mintSubjectRevocation(
          { ...revocation, tenant: "apollo" } as typeof revocation,
          key,
        ),
      /tenant is not a subject revocation claim/u,
    );
  });
});
