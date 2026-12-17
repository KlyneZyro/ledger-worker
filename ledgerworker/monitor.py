"""Monitor: turns ledger state into alerts and delivers them.
Run as its own service (compose) or a systemd timer."""
from __future__ import annotations

import logging
import time

import psycopg

from . import db
from .alerts import deliver_pending, raise_alert
from .config import Settings

log = logging.getLogger("ledgerworker.monitor")


def check(conn: psycopg.Connection, *, stale_after_s: int = 60, backlog_s: int = 300) -> int:
    raised = 0
    with conn.transaction():
        for w in conn.execute(
            """SELECT worker_id, EXTRACT(EPOCH FROM now() - last_seen)::int AS age,
                      to_char(date_trunc('hour', now()), 'YYYYMMDDHH24') AS bucket
               FROM worker_heartbeats WHERE last_seen < now() - make_interval(secs => %s)""",
            (stale_after_s,),
        ).fetchall():
            raised += raise_alert(conn, f"stale:{w['worker_id']}:{w['bucket']}", "high",
                                  f"Worker {w['worker_id']} silent for {w['age']}s")
        for j in conn.execute(
            """SELECT id, kind, client_id, attempts, last_error FROM jobs
               WHERE status = 'dead' AND finished_at > now() - interval '1 day'"""
        ).fetchall():
            raised += raise_alert(conn, f"dead-job:{j['id']}", "high",
                                  f"Job {j['id']} ({j['kind']}, client {j['client_id']}) is dead "
                                  f"after {j['attempts']} attempt(s): {j['last_error']}")
        backlog = conn.execute(
            """SELECT EXTRACT(EPOCH FROM now() - min(run_after))::int AS age,
                      to_char(date_trunc('hour', now()), 'YYYYMMDDHH24') AS bucket
               FROM jobs WHERE status = 'pending' AND run_after <= now()"""
        ).fetchone()
        if backlog["age"] is not None and backlog["age"] > backlog_s:
            raised += raise_alert(conn, f"backlog:{backlog['bucket']}", "medium",
                                  f"Oldest ready job has waited {backlog['age']}s; workers may be down")
    return raised


def run(settings: Settings, *, interval_s: int = 30, once: bool = False) -> None:
    conn = db.connect(settings.database_url, autocommit=True)
    while True:
        try:
            check(conn)
            with conn.transaction():
                deliver_pending(conn, settings.alert_webhook_url)
        except psycopg.OperationalError as exc:
            log.error("monitor DB error: %s", exc)
            conn = db.connect(settings.database_url, autocommit=True)
        if once:
            return
        time.sleep(interval_s)
