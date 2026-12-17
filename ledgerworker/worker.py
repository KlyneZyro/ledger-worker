"""Background worker: claim -> run handler -> complete, in a crash-safe loop.

Crash/restart story:
* kill -9 / OOM / power loss: the DB connection drops, Postgres releases the
  client advisory lock, the job's lease expires, another worker (or this one
  after systemd/Docker restarts it) reclaims it. Side effects are keyed by the
  job's idempotency key, so the retry does not repeat them.
* SIGTERM (deploy, docker stop): finish the current job, then exit cleanly.
* Hung handler: the heartbeat thread stops extending the lease and stops
  pinging the systemd watchdog, so the job is reclaimed and the process is
  restarted.
"""
from __future__ import annotations

import logging
import os
import signal
import socket
import threading
import time
import uuid
from pathlib import Path

import psycopg

from . import db, ledger
from .adapters import Adapters
from .alerts import raise_alert
from .config import Settings
from .errors import LeaseLost, PermanentError, RateLimited
from .handlers import Context, dispatch
from .retry import backoff_seconds
from .sdnotify import notify

log = logging.getLogger("ledgerworker.worker")


def build_adapters(settings: Settings) -> Adapters:
    if settings.adapters == "live":
        from .adapters.live import build_live
        return build_live()
    from .adapters.fakes import build_fakes
    adapters = build_fakes(settings.database_url)
    delay = float(os.environ.get("FAKE_DELAY_S", "0"))  # test hook: slow "provider"
    if delay:
        for fake in (adapters.email, adapters.sms, adapters.crm):
            fake.before_effect = lambda: time.sleep(delay)
    return adapters


class Worker:
    def __init__(self, settings: Settings, adapters: Adapters | None = None, worker_id: str | None = None):
        self.settings = settings
        self.worker_id = worker_id or f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:6]}"
        self.adapters = adapters or build_adapters(settings)
        self.conn = db.connect(settings.database_url, autocommit=True)
        self.current: ledger.Job | None = None
        self.progress_at = time.monotonic()
        self.jobs_done = 0
        self.stopping = threading.Event()
        self._hb_thread: threading.Thread | None = None

    # ---------- one job ----------
    def run_once(self) -> bool:
        self.progress_at = time.monotonic()
        job = ledger.claim(self.conn, self.worker_id, lease_seconds=self.settings.lease_seconds)
        if job is None:
            return False
        self.execute(job)
        return True

    def execute(self, job: ledger.Job) -> None:
        self.current = job
        log.info("job %s %s client=%s attempt=%s", job.id, job.kind, job.client_id, job.attempts)
        try:
            try:
                # Handler DB writes, child jobs and the 'done' mark commit
                # together or not at all.
                with self.conn.transaction():
                    result = dispatch(Context(self.conn, self.adapters), job)
                    ledger.complete(self.conn, job, result)
                self.jobs_done += 1
            except LeaseLost as exc:
                log.warning("discarding result: %s", exc)
            except Exception as exc:  # noqa: BLE001 - every failure must be recorded
                self._record_failure(job, exc)
        finally:
            self.current = None
            ledger.release_client(self.conn, job.client_id)

    def _record_failure(self, job: ledger.Job, exc: Exception) -> None:
        if isinstance(exc, PermanentError):
            retry_in = None
        elif isinstance(exc, RateLimited):
            retry_in = exc.retry_after
        else:
            retry_in = backoff_seconds(job.attempts)
        error = f"{type(exc).__name__}: {exc}"
        try:
            with self.conn.transaction():
                status = ledger.fail(self.conn, job, error, retry_in=retry_in)
                if status == "dead":
                    raise_alert(self.conn, f"dead-job:{job.id}", "high",
                                f"Job {job.id} ({job.kind}, client {job.client_id}) is dead after "
                                f"{job.attempts} attempt(s): {error}")
            log.warning("job %s failed (%s) -> %s", job.id, error, status)
        except LeaseLost as lost:
            log.warning("could not record failure: %s", lost)

    # ---------- heartbeat ----------
    def heartbeat(self, conn: psycopg.Connection) -> None:
        stuck = time.monotonic() - self.progress_at > self.settings.lease_seconds * 3 and self.current
        job = self.current
        conn.execute(
            """
            INSERT INTO worker_heartbeats (worker_id, hostname, pid, current_job_id, jobs_done)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (worker_id) DO UPDATE SET last_seen = now(),
              current_job_id = EXCLUDED.current_job_id, jobs_done = EXCLUDED.jobs_done
            """,
            (self.worker_id, socket.gethostname(), os.getpid(), job.id if job else None, self.jobs_done),
        )
        if stuck:
            log.error("job %s looks hung; letting lease expire and watchdog fire", job.id if job else None)
            return
        if job is not None:
            ledger.extend_lease(conn, job, self.settings.lease_seconds)
        if self.settings.heartbeat_file:
            Path(self.settings.heartbeat_file).touch()
        notify("WATCHDOG=1")

    def _heartbeat_loop(self) -> None:
        conn = None
        while not self.stopping.is_set():
            try:
                if conn is None or conn.closed:
                    conn = db.connect(self.settings.database_url, autocommit=True)
                self.heartbeat(conn)
            except psycopg.Error as exc:
                log.warning("heartbeat failed: %s", exc)
                conn = None
            self.stopping.wait(self.settings.heartbeat_seconds)
        if conn is not None:
            conn.close()

    # ---------- main loop ----------
    def run(self) -> None:
        for sig in (signal.SIGTERM, signal.SIGINT):
            signal.signal(sig, lambda *_: self.stopping.set())
        self._hb_thread = threading.Thread(target=self._heartbeat_loop, name="heartbeat", daemon=True)
        self._hb_thread.start()
        notify("READY=1")
        log.info("worker %s started", self.worker_id)
        idle, failures = 0.2, 0
        while not self.stopping.is_set():
            try:
                did_work = self.run_once()
                failures = 0
            except psycopg.OperationalError as exc:  # DB restart / network blip
                failures += 1
                wait = backoff_seconds(failures, base=1, cap=30)
                log.error("database unavailable (%s); reconnecting in %.1fs", exc, wait)
                self.stopping.wait(wait)
                try:
                    self.conn.close()
                    self.conn = db.connect(self.settings.database_url, autocommit=True)
                except psycopg.OperationalError:
                    pass
                continue
            idle = 0.2 if did_work else min(idle * 2, 2.0)
            if not did_work:
                self.stopping.wait(idle)
        notify("STOPPING=1")
        log.info("worker %s stopped after %s jobs", self.worker_id, self.jobs_done)
        self.conn.close()
