import { Buffer } from "node:buffer";
import { type KeyObject } from "node:crypto";

import {
  audience,
  keyId,
  name,
  refuse,
  unsigned,
  wellFormed,
} from "./claims.js";
import { signatureUnder, signUnder } from "./mint.js";

/**
 * Prefixed to a fence order's payload before signing, so that neither a
 * dataset grant nor a tenant order verifies as one.
 */
export const FENCE_ORDER_SIGNING_DOMAIN = "calque.authorization-fence.v1\0";

/** The longest validity window Calque accepts for a fence order: 5 minutes. */
export const MAX_FENCE_ORDER_LIFETIME_SECONDS = 5 * 60;

/**
 * Prefixed to a subject revocation's payload before signing, so that no other
 * signature of the grant key verifies as one.
 */
export const SUBJECT_REVOCATION_SIGNING_DOMAIN =
  "calque.subject-revocation.v1\0";

/** The longest validity window Calque accepts for a revocation: 5 minutes. */
export const MAX_SUBJECT_REVOCATION_LIFETIME_SECONDS = 5 * 60;

/** Prefixed to a revocation barrier's preimage before signing. */
export const REVOCATION_BARRIER_SIGNING_DOMAIN =
  "calque.change.revocation-barrier.v2\0";

const MAX_BARRIER_ID_BYTES = 128;
const MAX_CURSOR_BYTES = 2 * 1024;
const SCOPE_HASH = /^[0-9a-f]{64}$/u;

/** Everything a fence order states except its version, which is always 1. */
export interface FenceOrderClaims {
  readonly keyId: string;
  readonly audience: string;
  /** The generation in force, which every outstanding grant carries. */
  readonly revokedGeneration: number;
  /** The generation to put in force, later than `revokedGeneration`. */
  readonly effectiveGeneration: number;
  readonly issuedAtUnixSeconds: number;
  readonly expiresAtUnixSeconds: number;
}

/** Everything a subject revocation states except its version, always 1. */
export interface SubjectRevocationClaims {
  readonly keyId: string;
  readonly audience: string;
  /** Whose grants to revoke, exactly as their `subject` spells it. */
  readonly subject: string;
  readonly issuedAtUnixSeconds: number;
  readonly expiresAtUnixSeconds: number;
}

/** One unsigned barrier, as `POST /v1/authorization/fence` answers it. */
export interface RevocationBarrierDraft {
  readonly barrierId: string;
  readonly barrierCursor: string;
  readonly revokedAuthorizationGeneration: number;
  readonly effectiveAuthorizationGeneration: number;
  readonly revokedAuthorizationScopeHash: string;
  readonly issuedAtUnixMicros: number;
}

/** One entry of the body `POST /v1/authorization/barriers` takes. */
export interface SignedRevocationBarrier {
  readonly barrierId: string;
  readonly signingKeyId: string;
  readonly signature: string;
}

const FENCE_ORDER_CLAIMS = new Set([
  "keyId",
  "audience",
  "revokedGeneration",
  "effectiveGeneration",
  "issuedAtUnixSeconds",
  "expiresAtUnixSeconds",
]);

const SUBJECT_REVOCATION_CLAIMS = new Set([
  "keyId",
  "audience",
  "subject",
  "issuedAtUnixSeconds",
  "expiresAtUnixSeconds",
]);

/**
 * The order the backend posts as `{"order": …}` to
 * `POST /v1/authorization/revocations`: it ends every grant `subject` was
 * issued until now, and nobody else's. Post it once the subject's new access
 * is committed. `auth()` has to take a grant's `issuedAtUnixSeconds` before it
 * reads the subject's access: a grant made from the old access is then dated
 * before the order, which covers it.
 */
export function mintSubjectRevocation(
  claims: SubjectRevocationClaims,
  key: KeyObject,
): string {
  for (const field of Object.keys(claims))
    if (!SUBJECT_REVOCATION_CLAIMS.has(field))
      refuse(
        `${field} is not a subject revocation claim; Calque refuses a payload with an unknown field`,
      );
  const issued = unsigned("issuedAtUnixSeconds", claims.issuedAtUnixSeconds);
  const expires = unsigned("expiresAtUnixSeconds", claims.expiresAtUnixSeconds);
  if (
    expires <= issued ||
    expires - issued > MAX_SUBJECT_REVOCATION_LIFETIME_SECONDS
  )
    refuse(
      `a subject revocation is valid for 1 to ${String(MAX_SUBJECT_REVOCATION_LIFETIME_SECONDS)} s`,
    );
  const payload = [
    `"version":1`,
    `"keyId":${JSON.stringify(keyId(claims.keyId))}`,
    `"audience":${JSON.stringify(audience(claims.audience))}`,
    `"subject":${JSON.stringify(name("subject", claims.subject))}`,
    `"issuedAtUnixSeconds":${String(issued)}`,
    `"expiresAtUnixSeconds":${String(expires)}`,
  ].join(",");
  return signUnder(
    SUBJECT_REVOCATION_SIGNING_DOMAIN,
    Buffer.from(`{${payload}}`, "utf8"),
    key,
  );
}

/**
 * The order the backend posts as `{"order": …}` to
 * `POST /v1/authorization/fence`: it retires the generation every outstanding
 * grant carries and puts a later one in force. Signed with the grant key,
 * which only the backend holds, so no browser can retire a generation.
 */
export function mintFenceOrder(
  claims: FenceOrderClaims,
  key: KeyObject,
): string {
  for (const field of Object.keys(claims))
    if (!FENCE_ORDER_CLAIMS.has(field))
      refuse(
        `${field} is not a fence order claim; Calque refuses a payload with an unknown field`,
      );
  const revoked = unsigned("revokedGeneration", claims.revokedGeneration);
  const effective = unsigned("effectiveGeneration", claims.effectiveGeneration);
  if (effective <= revoked)
    refuse("effectiveGeneration must be later than revokedGeneration");
  const issued = unsigned("issuedAtUnixSeconds", claims.issuedAtUnixSeconds);
  const expires = unsigned("expiresAtUnixSeconds", claims.expiresAtUnixSeconds);
  if (expires <= issued || expires - issued > MAX_FENCE_ORDER_LIFETIME_SECONDS)
    refuse(
      `a fence order is valid for 1 to ${String(MAX_FENCE_ORDER_LIFETIME_SECONDS)} s`,
    );
  const payload = [
    `"version":1`,
    `"keyId":${JSON.stringify(keyId(claims.keyId))}`,
    `"audience":${JSON.stringify(audience(claims.audience))}`,
    `"revokedGeneration":${String(revoked)}`,
    `"effectiveGeneration":${String(effective)}`,
    `"issuedAtUnixSeconds":${String(issued)}`,
    `"expiresAtUnixSeconds":${String(expires)}`,
  ].join(",");
  return signUnder(
    FENCE_ORDER_SIGNING_DOMAIN,
    Buffer.from(`{${payload}}`, "utf8"),
    key,
  );
}

function lengthPrefixed(field: Buffer): Buffer {
  const prefix = Buffer.alloc(4);
  prefix.writeUInt32BE(field.length);
  return Buffer.concat([prefix, field]);
}

function unsigned64(value: number): Buffer {
  const bytes = Buffer.alloc(8);
  bytes.writeBigUInt64BE(BigInt(value));
  return bytes;
}

function text(field: string, value: unknown, maxBytes: number): Buffer {
  const bytes = Buffer.from(wellFormed(field, value), "utf8");
  if (bytes.length === 0 || bytes.length > maxBytes)
    refuse(`${field} must be 1 to ${String(maxBytes)} bytes`);
  return bytes;
}

/**
 * The application's signature over one barrier Calque drafted, which tells
 * every page of the retired generation to discard what it holds. A page
 * created with `grantVerificationKey` verifies it against that key, so sign
 * with the key that option names.
 *
 * The signature covers the draft and the key id. A draft whose fields no page
 * would accept is refused with `GrantRefused`.
 */
export function signRevocationBarrier(
  draft: RevocationBarrierDraft,
  signingKeyId: string,
  key: KeyObject,
): SignedRevocationBarrier {
  const barrierId = text("barrierId", draft.barrierId, MAX_BARRIER_ID_BYTES);
  const cursor = text("barrierCursor", draft.barrierCursor, MAX_CURSOR_BYTES);
  const scopeHash = wellFormed(
    "revokedAuthorizationScopeHash",
    draft.revokedAuthorizationScopeHash,
  );
  if (!SCOPE_HASH.test(scopeHash))
    refuse("revokedAuthorizationScopeHash must be 64 lowercase hex digits");
  const revoked = unsigned(
    "revokedAuthorizationGeneration",
    draft.revokedAuthorizationGeneration,
  );
  if (revoked === 0)
    refuse("revokedAuthorizationGeneration must be greater than zero");
  const effective = unsigned(
    "effectiveAuthorizationGeneration",
    draft.effectiveAuthorizationGeneration,
  );
  if (effective <= revoked)
    refuse(
      "effectiveAuthorizationGeneration must be later than revokedAuthorizationGeneration",
    );
  const issued = unsigned("issuedAtUnixMicros", draft.issuedAtUnixMicros);
  if (issued === 0) refuse("issuedAtUnixMicros must be greater than zero");

  const preimage = Buffer.concat([
    lengthPrefixed(barrierId),
    lengthPrefixed(Buffer.from(keyId(signingKeyId), "utf8")),
    lengthPrefixed(cursor),
    lengthPrefixed(Buffer.from(scopeHash, "hex")),
    unsigned64(revoked),
    unsigned64(effective),
    unsigned64(issued),
  ]);
  return {
    barrierId: draft.barrierId,
    signingKeyId,
    signature: signatureUnder(
      REVOCATION_BARRIER_SIGNING_DOMAIN,
      preimage,
      key,
    ).toString("base64url"),
  };
}
