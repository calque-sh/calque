import { createSyncClient, type SyncAuth } from "@calque/client";
import {
  renderedConnection,
  startedAuth,
} from "@calque/client/bootstrap-start";
import { schema } from "./calque.generated.js";

const connection = renderedConnection();

/**
 * The demo deployment builds the showcase with `VITE_GRANT_URL` naming its
 * gateway's grant route. A grant lasts at most 15 minutes, so there the page
 * starts with the grant rendered into it and asks that route for a fresh one
 * when the client next authenticates, reusing a grant fetched in the last 5
 * minutes so a write does not wait on the gateway. Without it, under
 * `calque dev` and `pnpm incidents`, the rendered connection is all there is.
 */
const grantUrl: string | undefined = import.meta.env.VITE_GRANT_URL;
const GRANT_REUSE_MS = 5 * 60 * 1000;
let lastGrant: { auth: Promise<SyncAuth>; fetchedAt: number } | undefined;

function fetchGrant(url: string): Promise<SyncAuth> {
  const now = Date.now();
  if (lastGrant !== undefined && now - lastGrant.fetchedAt < GRANT_REUSE_MS) {
    return lastGrant.auth;
  }
  const entry = { auth: requestGrant(url), fetchedAt: now };
  lastGrant = entry;
  entry.auth.catch(() => {
    if (lastGrant === entry) lastGrant = undefined;
  });
  return entry.auth;
}

async function requestGrant(url: string): Promise<SyncAuth> {
  const response = await fetch(url, { method: "POST" });
  if (!response.ok) {
    throw new Error(`grant request failed with ${response.status}`);
  }
  const { bearerToken } = (await response.json()) as { bearerToken: string };
  return { bearerToken };
}

export const client = createSyncClient({
  endpoint: connection.endpoint,
  auth: grantUrl ? startedAuth(() => fetchGrant(grantUrl)) : () => connection,
  schema,
});

export const { db } = client;
