"""The ivrit.ai app's files on the edges' own GPUs.

The app's server holds a credit for each file it transcribes (credits.py). A credit
from the "edges" pool means an edge runs the file instead of RunPod: the server hands
the hub a task - where to fetch the file and how to transcribe it, as it would ask
RunPod - and polls it for the segments.

Voice messages come first. An edge takes a task only when it is idle and no voice
message is waiting (queue_api.lease), runs it to completion, and takes no voice
message meanwhile; the pool's capacity is the edges taking files, less
EDGE_FILE_RESERVE of them, so that many are always free for voice messages. Beyond
that, files keep every edge that would otherwise sit idle busy.

An edge that dies mid-task stops reporting; its task's lease lapses, and another edge
takes it, up to TASK_ATTEMPTS times. The edges fetch the file from the app's server
themselves (a signed link, as RunPod does); the hub keeps only the segments, until the
server has them.
"""

import json
import os

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.concurrency import run_in_threadpool

import credits
import db
import queue_api
import stats

EDGES = "edges"

# Edges, of those taking files, left to voice messages alone.
RESERVE = int(os.environ.get("EDGE_FILE_RESERVE", "1"))
# An edge counts as taking files this long after it last said so.
SEEN_SECONDS = 90
# A task's lease: an edge reports on it more often than this while it runs.
TASK_LEASE = int(os.environ.get("EDGE_TASK_LEASE_SECONDS", "120"))
TASK_ATTEMPTS = 3
# A task no edge has taken by then fails: the edges are gone.
UNCLAIMED_SECONDS = int(os.environ.get("EDGE_TASK_UNCLAIMED_SECONDS", "900"))


def init_db(cur):
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS edge_tasks (
          job_id       TEXT PRIMARY KEY,
          spec         JSONB NOT NULL,
          status       TEXT NOT NULL DEFAULT 'queued',
          edge         TEXT,
          lease_handle TEXT,
          visible_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
          attempts     INT NOT NULL DEFAULT 0,
          progress     JSONB,
          segments     JSONB,
          error        TEXT,
          created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        """
    )
    cur.execute("CREATE INDEX IF NOT EXISTS edge_tasks_handle_idx ON edge_tasks (lease_handle);")
    cur.execute("CREATE TABLE IF NOT EXISTS file_edges (edge TEXT PRIMARY KEY, seen_at TIMESTAMPTZ NOT NULL);")


def seen(edge):
    """This edge takes files (it said so as it leased, or it is running one)."""
    with db.pool().connection() as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO file_edges (edge, seen_at) VALUES (%s, now()) "
            "ON CONFLICT (edge) DO UPDATE SET seen_at = now();",
            (edge,),
        )
        conn.commit()


def capacity(cur):
    """Files the edges may run at once."""
    cur.execute(
        "SELECT count(*) AS n FROM file_edges WHERE seen_at > now() - make_interval(secs => %s::double precision);",
        (SEEN_SECONDS,),
    )
    return max(0, int(cur.fetchone()["n"]) - RESERVE)


def take(edge):
    """The oldest task no edge holds, for an idle edge; None if there is none. The caller
    has just found no voice message waiting."""
    with db.pool().connection() as conn, conn.cursor() as cur:
        cur.execute(
            """
            WITH picked AS MATERIALIZED (
              SELECT job_id FROM edge_tasks
              WHERE status IN ('queued', 'running') AND visible_at <= now() AND attempts < %(attempts)s
              ORDER BY created_at
              FOR UPDATE SKIP LOCKED
              LIMIT 1
            )
            UPDATE edge_tasks t SET
              status       = 'running',
              edge         = %(edge)s,
              lease_handle = gen_random_uuid()::text,
              visible_at   = now() + make_interval(secs => %(lease)s::double precision),
              attempts     = t.attempts + 1,
              progress     = NULL
            FROM picked p
            WHERE t.job_id = p.job_id
            RETURNING t.lease_handle AS handle, t.job_id, t.spec;
            """,
            {"attempts": TASK_ATTEMPTS, "edge": edge, "lease": TASK_LEASE},
        )
        row = cur.fetchone()
        conn.commit()
    return dict(row) if row else None


def forget(cur, job_id):
    """The app's server has the job's outcome: its task is done with."""
    cur.execute("DELETE FROM edge_tasks WHERE job_id = %s;", (job_id,))


def sweep(cur):
    cur.execute(
        "UPDATE edge_tasks SET status = 'failed', error = 'unclaimed' "
        "WHERE status = 'queued' AND created_at < now() - make_interval(secs => %s::double precision);",
        (UNCLAIMED_SECONDS,),
    )
    cur.execute(
        "UPDATE edge_tasks SET status = 'failed', error = 'failed_repeatedly' "
        "WHERE status = 'running' AND visible_at <= now() AND attempts >= %s;",
        (TASK_ATTEMPTS,),
    )
    # Its job is over and its server never came back for it.
    cur.execute(
        "DELETE FROM edge_tasks t WHERE created_at < now() - interval '1 day' "
        "AND NOT EXISTS (SELECT 1 FROM queue_messages q WHERE q.job_id = t.job_id);"
    )
    cur.execute("DELETE FROM file_edges WHERE seen_at < now() - interval '7 days';")


# --- the edges' API

edge_files_api = APIRouter()


# Looked up per request: this module is imported while queue_api and credits still load.
def _edge(request: Request):
    return queue_api.require_edge(request)


def _holder(request: Request):
    return credits.require_holder(request)


def _progress(handle, progress):
    with db.pool().connection() as conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE edge_tasks SET visible_at = now() + make_interval(secs => %s::double precision), "
            "progress = coalesce(%s, progress) "
            "WHERE lease_handle = %s AND status = 'running' RETURNING job_id;",
            (TASK_LEASE, json.dumps(progress) if progress else None, handle),
        )
        row = cur.fetchone()
        conn.commit()
    return row is not None


@edge_files_api.post("/queue/task/progress")
async def task_progress(request: Request, edge: str = Depends(_edge)):
    """{handle, percent?, stage?, uptime_seconds?}: keeps the task's lease, and stands in
    for the lease's heartbeat while the edge runs a file. 409 if the lease is lost."""
    payload = await queue_api._json_body(request)
    handle = payload.get("handle")
    if not handle:
        raise HTTPException(status_code=400, detail="handle required")
    report = {k: payload[k] for k in ("percent", "stage") if payload.get(k) is not None}
    held = await run_in_threadpool(_progress, handle, report or None)
    await run_in_threadpool(seen, edge)
    await run_in_threadpool(_heartbeat, edge, float(payload.get("uptime_seconds") or 0),
                            request.client.host if request.client else None)
    if not held:
        raise HTTPException(status_code=409, detail="task no longer held")
    return {"ok": True}


def _heartbeat(edge, uptime, client_ip):
    with db.pool().connection() as conn, conn.cursor() as cur:
        stats.heartbeat(cur, edge, uptime, None, client_ip)
        conn.commit()


def _done(handle, segments, error):
    with db.pool().connection() as conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE edge_tasks SET status = %s, segments = %s, error = %s, progress = NULL "
            "WHERE lease_handle = %s AND status = 'running' RETURNING job_id;",
            ("failed" if error else "done", None if error else json.dumps(segments), error, handle),
        )
        if cur.fetchone() is None:
            # A retry of this very call is fine; a lease lost to another edge is not.
            cur.execute("SELECT 1 FROM edge_tasks WHERE lease_handle = %s AND status IN ('done', 'failed');",
                        (handle,))
            return cur.fetchone() is not None
        conn.commit()
    return True


@edge_files_api.post("/queue/task/done")
async def task_done(request: Request, edge: str = Depends(_edge)):
    """{handle, segments} or {handle, error}: the task's outcome. Safe to retry; 409 if
    the lease was lost."""
    payload = await queue_api._json_body(request)
    handle, segments, error = payload.get("handle"), payload.get("segments"), payload.get("error")
    if not handle or (error is None and not isinstance(segments, list)):
        raise HTTPException(status_code=400, detail="handle and segments or error required")
    if not await run_in_threadpool(_done, handle, segments, str(error) if error is not None else None):
        raise HTTPException(status_code=409, detail="task no longer held")
    return {"ok": True}


# --- the app server's API

def _submit(handle, spec):
    with db.pool().connection() as conn, conn.cursor() as cur:
        cur.execute(
            f"SELECT id, job_id FROM queue_messages WHERE receipt_handle = %s AND pool = %s "
            f"AND {queue_api.LIVE} FOR UPDATE;",
            (handle, EDGES),
        )
        row = cur.fetchone()
        if row is None:
            return False
        # A new task for the job, from the start: an earlier one's edge loses its lease.
        cur.execute(
            """
            INSERT INTO edge_tasks (job_id, spec) VALUES (%s, %s)
            ON CONFLICT (job_id) DO UPDATE SET
              spec = EXCLUDED.spec, status = 'queued', edge = NULL, lease_handle = NULL,
              visible_at = now(), attempts = 0, progress = NULL, segments = NULL, error = NULL,
              created_at = now();
            """,
            (row["job_id"], json.dumps(spec)),
        )
        # So that a credit granted again after a lapse stays with the edges, and its
        # server finds the task instead of starting over.
        cur.execute("UPDATE queue_messages SET backend_ref = %s WHERE id = %s;",
                    (json.dumps({"edge": True}), row["id"]))
        queue_api.notify(cur)
        conn.commit()
    return True


@edge_files_api.post("/credits/task")
async def submit(request: Request, holder: str = Depends(_holder)):
    """{handle, spec: {url, model, engine, diarize, language?}}: run the job of this
    credit (from the edges pool) on an edge. 409 if the credit is not held, or is not
    the edges'."""
    payload = await queue_api._json_body(request)
    handle, spec = payload.get("handle"), payload.get("spec")
    if not handle or not isinstance(spec, dict) or not spec.get("url") or not spec.get("model"):
        raise HTTPException(status_code=400, detail="handle and spec (url, model) required")
    if not await run_in_threadpool(_submit, handle, spec):
        raise HTTPException(status_code=409, detail="no edges credit held")
    return {"ok": True}


def _task(job_id, app):
    # An app with a token of its own reads only its own jobs' tasks.
    mine, scope = ("AND EXISTS (SELECT 1 FROM credit_jobs c WHERE c.job_id = t.job_id "
                   "AND coalesce(c.spec->>'app', '') = %s)", (app,)) if app else ("", ())
    with db.pool().connection() as conn, conn.cursor() as cur:
        cur.execute(
            f"SELECT status, progress, error, attempts, segments FROM edge_tasks t WHERE t.job_id = %s {mine};",
            (job_id, *scope),
        )
        row = cur.fetchone()
    if row is None:
        return None
    out = {k: row[k] for k in ("status", "attempts")}
    for k in ("progress", "error", "segments"):
        if row[k] is not None:
            out[k] = row[k]
    return out


@edge_files_api.get("/credits/task/{job_id}")
async def task(request: Request, job_id: str, holder: str = Depends(_holder)):
    """The job's task: {status: queued|running|done|failed, attempts, progress?, error?,
    segments? (once done)}. 404 if it has none."""
    found = await run_in_threadpool(_task, job_id, request.state.app)
    if found is None:
        raise HTTPException(status_code=404, detail="no task")
    return found
