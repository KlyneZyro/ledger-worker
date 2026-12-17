"""Crash and restart recovery.

These use real processes and real connection loss where it matters: a worker
is SIGKILLed mid-job and a fresh worker must finish the job exactly once.
"""
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

from ledgerworker import db, ledger
from ledgerworker.errors import LeaseLost
from ledgerworker.handlers import Context, dispatch

from .conftest import DATABASE_URL, drain, provider_calls

ROOT = Path(__file__).resolve().parents[1]


def wait_for(predicate, timeout=15.0, interval=0.1):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(interval)
    raise AssertionError("condition not met in time")


def job_row(conn, key):
    return conn.execute("SELECT * FROM jobs WHERE idempotency_key = %s", (key,)).fetchone()


def enqueue_email(conn, key="crash-1", client_id="acme"):
    with conn.transaction():
        ledger.enqueue(conn, idempotency_key=key, client_id=client_id, kind="send_email",
                       payload={"to": "lead@example.com", "subject": "Hi", "text": "Hello"})


def spawn_worker(**env):
    full_env = {**os.environ, "DATABASE_URL": DATABASE_URL, "LEASE_SECONDS": "2",
                "HEARTBEAT_SECONDS": "0.5", "LOG_LEVEL": "WARNING", **env}
    return subprocess.Popen([sys.executable, "-m", "ledgerworker", "worker"], cwd=ROOT, env=full_env)


def test_sigkill_mid_job_is_reclaimed_and_runs_once(conn, make_worker):
    enqueue_email(conn)
    proc = spawn_worker(FAKE_DELAY_S="30")  # "provider" hangs; we kill the worker inside the call
    try:
        wait_for(lambda: job_row(conn, "crash-1")["status"] == "running")
        os.kill(proc.pid, signal.SIGKILL)
        proc.wait(timeout=10)
    finally:
        if proc.poll() is None:
            proc.kill()

    row = job_row(conn, "crash-1")
    assert row["status"] == "running" and row["attempts"] == 1  # orphaned, as after a real crash
    # Postgres drops the dead session, releasing its client advisory lock.
    wait_for(lambda: conn.execute(
        "SELECT count(*) AS n FROM pg_locks WHERE locktype = 'advisory'").fetchone()["n"] == 0)

    survivor = make_worker(worker_id="survivor")
    wait_for(lambda: survivor.run_once(), timeout=10)  # succeeds once the 2s lease expires

    row = job_row(conn, "crash-1")
    assert row["status"] == "done" and row["attempts"] == 2 and row["lease_owner"] is None
    calls = provider_calls(conn, "fake_resend")
    assert len(calls) == 1 and calls[0]["replays"] == 0


class SimulatedCrash(BaseException):
    """BaseException so nothing in the worker 'handles' it, like a SIGKILL."""


def test_crash_after_side_effect_before_commit_does_not_resend(conn, make_worker):
    enqueue_email(conn, key="crash-2")
    w1 = make_worker(worker_id="W1")
    job = ledger.claim(w1.conn, "W1", lease_seconds=1)
    with pytest.raises(SimulatedCrash), w1.conn.transaction():
        dispatch(Context(w1.conn, w1.adapters), job)  # email "sent" (provider recorded it)
        raise SimulatedCrash()                        # ...but we die before marking done
    w1.conn.close()                                       # process gone -> session + lock gone
    assert job_row(conn, "crash-2")["status"] == "running"

    time.sleep(1.1)  # lease expires
    w2 = make_worker(worker_id="W2")
    assert w2.run_once()

    row = job_row(conn, "crash-2")
    assert row["status"] == "done" and row["attempts"] == 2
    assert row["result"]["replayed"] is True  # provider returned the stored response
    calls = provider_calls(conn, "fake_resend")
    assert len(calls) == 1 and calls[0]["replays"] == 1  # still exactly one email


def test_crash_mid_fanout_rolls_back_children(conn, make_worker):
    with conn.transaction():
        ledger.enqueue(conn, idempotency_key="lead-1", client_id="acme", kind="lead_intake",
                       payload={"lead": {"email": "a@example.com", "phone": "+15550001111"}})
    w1 = make_worker(worker_id="W1")
    job = ledger.claim(w1.conn, "W1", lease_seconds=1)
    with pytest.raises(SimulatedCrash), w1.conn.transaction():
        dispatch(Context(w1.conn, w1.adapters), job)  # enqueues 3 child jobs
        raise SimulatedCrash()
    w1.conn.close()
    assert conn.execute("SELECT count(*) AS n FROM jobs").fetchone()["n"] == 1  # children rolled back

    time.sleep(1.1)
    w2 = make_worker(worker_id="W2")
    drain(w2)
    assert conn.execute("SELECT count(*) AS n FROM jobs WHERE status = 'done'").fetchone()["n"] == 4
    assert len(provider_calls(conn)) == 3


def test_worker_that_lost_its_lease_cannot_commit(conn, make_worker):
    """Network partition: W1's DB session drops (lock released), its lease
    expires, W2 reclaims and finishes. When W1 comes back its write is fenced."""
    enqueue_email(conn, key="fence-1")
    w1 = make_worker(worker_id="W1")
    stale_job = ledger.claim(w1.conn, "W1", lease_seconds=1)
    w1.conn.close()
    time.sleep(1.1)

    w2 = make_worker(worker_id="W2")
    assert w2.run_once()

    w1_new_conn = db.connect(DATABASE_URL, autocommit=True)
    try:
        with pytest.raises(LeaseLost), w1_new_conn.transaction():
            ledger.complete(w1_new_conn, stale_job, {"from": "W1"})
        with pytest.raises(LeaseLost), w1_new_conn.transaction():
            ledger.fail(w1_new_conn, stale_job, "late failure", retry_in=5)
    finally:
        w1_new_conn.close()
    row = job_row(conn, "fence-1")
    assert row["status"] == "done" and row["attempts"] == 2
    assert row["result"].get("from") != "W1"  # W2's result stands


def test_heartbeat_extends_lease_but_not_for_hung_jobs(conn, make_worker):
    enqueue_email(conn, key="hb-1")
    w = make_worker(worker_id="HB")
    job = ledger.claim(w.conn, "HB", lease_seconds=2)
    w.current = job
    before = job_row(conn, "hb-1")["lease_expires_at"]
    time.sleep(0.3)
    w.heartbeat(conn)
    extended = job_row(conn, "hb-1")["lease_expires_at"]
    assert extended > before
    hb = conn.execute("SELECT * FROM worker_heartbeats WHERE worker_id = 'HB'").fetchone()
    assert hb["current_job_id"] == job.id

    w.progress_at -= 3600  # handler has been stuck for an hour
    time.sleep(0.3)
    w.heartbeat(conn)
    assert job_row(conn, "hb-1")["lease_expires_at"] == extended  # lease left to expire


def test_sigterm_finishes_current_job_then_exits(conn):
    enqueue_email(conn, key="term-1")
    proc = spawn_worker(FAKE_DELAY_S="1.5")
    try:
        wait_for(lambda: job_row(conn, "term-1")["status"] == "running")
        proc.send_signal(signal.SIGTERM)
        assert proc.wait(timeout=15) == 0
    finally:
        if proc.poll() is None:
            proc.kill()
    row = job_row(conn, "term-1")
    assert row["status"] == "done" and row["attempts"] == 1


def test_worker_survives_database_restart_window(conn, make_worker, monkeypatch):
    """If the DB connection dies between jobs, run() reconnects instead of crashing."""
    enqueue_email(conn, key="db-1")
    w = make_worker(worker_id="DB")
    conn.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid = %s",
                 (w.conn.info.backend_pid,))
    calls = {"n": 0}
    real_run_once = w.run_once

    def run_once():
        calls["n"] += 1
        if calls["n"] > 3:
            w.stopping.set()
        return real_run_once()

    monkeypatch.setattr(w, "run_once", run_once)
    monkeypatch.setattr("ledgerworker.worker.backoff_seconds", lambda *a, **k: 0.01)
    monkeypatch.setattr("signal.signal", lambda *a, **k: None)
    w.run()
    assert job_row(conn, "db-1")["status"] == "done"
