import { and, eq } from "@calque/client";
import { useLiveQuery, usePendingWrite } from "@calque/react";
import { useRef, useState } from "react";
import { db } from "../client.js";
import { useElapsed, useReady } from "./ready.js";

const openIssues = db.issues
  .query()
  .where(and(eq("status", "unresolved"), eq("is_sentinel", false)))
  .select("id", "title", "priority", "updated_at")
  .orderBy("priority", "desc")
  .orderBy("updated_at", "desc")
  .orderBy("id")
  .limit(1);

const unresolvedCount = db.issues
  .query()
  .where(and(eq("status", "unresolved"), eq("is_sentinel", false)))
  .count();

export function IssueBar() {
  const open = useLiveQuery(openIssues);
  const unresolved = useLiveQuery(unresolvedCount);
  const pinned = useRef<string>(undefined);
  if (pinned.current === undefined && open.status === "ready")
    pinned.current = open.result[0]?.id;
  const id = pinned.current;

  const count =
    unresolved.status === "ready"
      ? (unresolved.result[0]?.count ?? 0)
      : undefined;
  useReady("unresolved", count !== undefined);

  return (
    <footer className="issue-bar" aria-label="Pinned open issue">
      {id === undefined ? (
        <span className="issue-title">Loading top incident…</span>
      ) : (
        <PinnedIssue id={id} unresolved={count} />
      )}
    </footer>
  );
}

function PinnedIssue({
  id,
  unresolved,
}: {
  readonly id: string;
  readonly unresolved: number | undefined;
}) {
  const detail = useLiveQuery(
    db.issues.query().where(eq("id", id)).select("title", "status", "priority"),
  );
  const write = usePendingWrite("issues", { id });
  const [since, setSince] = useState<number>();
  const wrote = useRef(false);
  if (write !== undefined) wrote.current = true;
  const confirmed = useElapsed(
    String(since),
    since,
    wrote.current && write === undefined,
  );
  const issue = detail.status === "ready" ? detail.result[0] : undefined;
  useReady("issue", issue !== undefined);
  if (!issue) return <span className="issue-title">Reading issue…</span>;

  const resolved = issue.status === "resolved";
  const setStatus = (status: string, timeStamp: number) => {
    wrote.current = false;
    setSince(timeStamp);
    void db.issues
      .update({ id }, { status, updated_at: new Date().toISOString() })
      .catch(reportError);
  };

  return (
    <>
      <span className="p-tag">P{issue.priority}</span>
      <span className="issue-title">{issue.title}</span>
      <div className="issue-meta">
        {write?.state === "submitting" ||
        write?.state === "awaiting_canonical_echo" ? (
          <span className="saving">Saving…</span>
        ) : write !== undefined ? (
          <span className="refused" role="alert">
            Refused ({write.state})
          </span>
        ) : confirmed !== undefined ? (
          <span
            className="confirmed"
            data-ms={Math.max(1, Math.round(confirmed))}
          >
            Confirmed {Math.max(1, Math.round(confirmed))} ms
          </span>
        ) : unresolved !== undefined ? (
          <span className="unresolved-count" data-unresolved={unresolved}>
            <b>{unresolved.toLocaleString("en-US")}</b> open
          </span>
        ) : null}
        <button
          type="button"
          className="act-btn"
          data-action={resolved ? "reopen" : "resolve"}
          onClick={(input) =>
            setStatus(resolved ? "unresolved" : "resolved", input.timeStamp)
          }
        >
          {resolved ? "✓ Resolved" : "Resolve"}
        </button>
      </div>
    </>
  );
}
