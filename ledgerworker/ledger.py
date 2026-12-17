"""The job ledger: enqueue, claim, complete, fail.

Guarantees (see README "Exactly-once"):
* A unit of work is enqueued at most once (UNIQUE idempotency_key).
* A job is claimed by one worker at a time (SELECT ... FOR UPDATE SKIP LOCKED).
* Only one job per client runs at a time (session advisory lock on client_id,
  held for the whole job and released automatically if the worker dies).
* A crashed worker's job is reclaimed after its lease expires.
* A worker that lost its lease cannot commit a result (fenced UPDATE).
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

import psycopg

from .errors import LeaseLost

ADVISORY_NAMESPACE = 7311  # first key of the two-int advisory lock: "client lock"


@dataclass
class Job:
    id: int
    idempotency_key: str
    client_id: str
    kind: str
    payload: dict[str, Any]
    attempts: int
    max_attempts: int
    lease_owner: str


def enqueue(
    conn: psycopg.Connection,
    *,
    idempotency_key: str,
    client_id: str,
    kind: str,
    payload: dict[str, Any] | None = None,
    max_attempts: int = 8,
    delay_s: float = 0,
) -> tuple[int, bool]:
    """Insert a job unless the key already exists. Returns (job_id, created).
    Runs inside the caller's transaction so it can be atomic with whatever
    caused it (an inbound webhook row, a parent job finishing)."""
    row = conn.execute(
        """
        INSERT INTO jobs (idempotency_key, client_id, kind, payload, max_attempts, run_after)
        VALUES (%s, %s, %s, %s, %s, now() + make_interval(secs => %s))
        ON CONFLICT (idempotency_key) DO NOTHING
        RETURNING id
        """,
        (idempotency_key, client_id, kind, json.dumps(payload or {}), max_attempts, delay_s),
    ).fetchone()
    if row:
        return row["id"], True
    existing = conn.execute(
        "SELECT id FROM jobs WHERE idempotency_key = %s", (idempotency_key,)
    ).fetchone()
    return existing["id"], False


def claim(
    conn: psycopg.Connection,
    worker_id: str,
    *,
    lease_seconds: int,
    batch: int = 20,
) -> Job | None:
    """Claim the next runnable job whose client is not busy.

    Candidates are row-locked with SKIP LOCKED so concurrent workers never
    wait on or double-claim the same row. For each candidate we try a
    *session* advisory lock on its client; the first one we get wins. That
    lock outlives this transaction and is released in ``release_client`` or
    by Postgres itself when the worker's connection dies (crash, kill -9).
    """
    with conn.transaction():
        candidates = conn.execute(
            """
            SELECT id, client_id FROM jobs
            WHERE run_after <= now()
              AND (status = 'pending'
                   OR (status = 'running' AND lease_expires_at < now()))
            ORDER BY run_after, id
            LIMIT %s
            FOR UPDATE SKIP LOCKED
            """,
            (batch,),
        ).fetchall()
        for cand in candidates:
            got = conn.execute(
                "SELECT pg_try_advisory_lock(%s, hashtext(%s)) AS ok",
                (ADVISORY_NAMESPACE, cand["client_id"]),
            ).fetchone()["ok"]
            if not got:
                continue  # another worker is busy with this client
            row = conn.execute(
                """
                UPDATE jobs
                SET status = 'running', attempts = attempts + 1, lease_owner = %s,
                    lease_expires_at = now() + make_interval(secs => %s), updated_at = now()
                WHERE id = %s
                RETURNING id, idempotency_key, client_id, kind, payload, attempts,
                          max_attempts, lease_owner
                """,
                (worker_id, lease_seconds, cand["id"]),
            ).fetchone()
            return Job(**row)
    return None


def release_client(conn: psycopg.Connection, client_id: str) -> None:
    conn.execute(
        "SELECT pg_advisory_unlock(%s, hashtext(%s))", (ADVISORY_NAMESPACE, client_id)
    )
    if not conn.autocommit:
        conn.commit()


def extend_lease(conn: psycopg.Connection, job: Job, lease_seconds: int) -> bool:
    cur = conn.execute(
        """
        UPDATE jobs SET lease_expires_at = now() + make_interval(secs => %s)
        WHERE id = %s AND lease_owner = %s AND attempts = %s AND status = 'running'
        """,
        (lease_seconds, job.id, job.lease_owner, job.attempts),
    )
    return cur.rowcount == 1


def complete(conn: psycopg.Connection, job: Job, result: dict[str, Any] | None) -> None:
    """Fenced on (lease_owner, attempts): if the lease expired and another
    worker reclaimed the job, attempts moved on and this matches 0 rows."""
    cur = conn.execute(
        """
        UPDATE jobs
        SET status = 'done', result = %s, lease_owner = NULL, lease_expires_at = NULL,
            last_error = NULL, finished_at = now(), updated_at = now()
        WHERE id = %s AND lease_owner = %s AND attempts = %s AND status = 'running'
        """,
        (json.dumps(result or {}), job.id, job.lease_owner, job.attempts),
    )
    if cur.rowcount != 1:
        raise LeaseLost(f"job {job.id} attempt {job.attempts} no longer owned by {job.lease_owner}")


def fail(
    conn: psycopg.Connection,
    job: Job,
    error: str,
    *,
    retry_in: float | None,
) -> str:
    """retry_in=None means permanent: mark dead. Returns the new status."""
    dead = retry_in is None or job.attempts >= job.max_attempts
    cur = conn.execute(
        """
        UPDATE jobs
        SET status = %s, last_error = %s, lease_owner = NULL, lease_expires_at = NULL,
            run_after = CASE WHEN %s THEN run_after
                             ELSE now() + make_interval(secs => %s) END,
            finished_at = CASE WHEN %s THEN now() ELSE NULL END,
            updated_at = now()
        WHERE id = %s AND lease_owner = %s AND attempts = %s AND status = 'running'
        """,
        ("dead" if dead else "pending", error[:2000], dead, retry_in or 0, dead,
         job.id, job.lease_owner, job.attempts),
    )
    if cur.rowcount != 1:
        raise LeaseLost(f"job {job.id} lost before recording failure")
    return "dead" if dead else "pending"


def stats(conn: psycopg.Connection) -> dict[str, Any]:
    rows = conn.execute("SELECT status, count(*) AS n FROM jobs GROUP BY status").fetchall()
    oldest = conn.execute(
        """SELECT EXTRACT(EPOCH FROM now() - min(run_after))::float AS age
           FROM jobs WHERE status = 'pending' AND run_after <= now()"""
    ).fetchone()["age"]
    return {"by_status": {r["status"]: r["n"] for r in rows}, "oldest_ready_pending_s": oldest}
