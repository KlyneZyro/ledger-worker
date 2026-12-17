"""Health checks, heartbeats and alerting."""
import os
import time

import httpx

from ledgerworker import ledger
from ledgerworker.__main__ import main
from ledgerworker.alerts import deliver_pending
from ledgerworker.monitor import check


def test_liveness_and_readiness(client):
    assert client.get("/healthz").json() == {"ok": True}
    assert client.get("/readyz").status_code == 200


def test_status_reports_queue_and_stale_workers(client, conn, make_worker):
    assert client.get("/status").json()["healthy"] is False  # no workers registered
    w = make_worker(worker_id="W1")
    w.heartbeat(conn)
    body = client.get("/status").json()
    assert body["healthy"] is True and body["workers"][0]["worker_id"] == "W1"

    conn.execute("UPDATE worker_heartbeats SET last_seen = now() - interval '5 minutes'")
    body = client.get("/status").json()
    assert body["healthy"] is False and body["workers"][0]["stale"] is True


def test_monitor_raises_each_alert_once_and_delivers(conn, make_worker):
    conn.execute("""INSERT INTO worker_heartbeats (worker_id, hostname, pid, last_seen)
                    VALUES ('ghost', 'h', 1, now() - interval '10 minutes')""")
    with conn.transaction():
        ledger.enqueue(conn, idempotency_key="bad", client_id="acme", kind="nope")
    make_worker().run_once()  # unknown kind -> dead job (worker raises the alert itself)
    with conn.transaction():
        ledger.enqueue(conn, idempotency_key="old", client_id="acme", kind="send_email",
                       payload={"to": "a@example.com", "subject": "s", "text": "t"})
    conn.execute("UPDATE jobs SET run_after = now() - interval '1 hour' WHERE idempotency_key = 'old'")

    assert check(conn) == 2  # stale worker + backlog; dead job alert already raised by worker
    assert check(conn) == 0  # deduplicated
    keys = sorted(r["dedupe_key"].split(":")[0] for r in conn.execute("SELECT dedupe_key FROM alerts"))
    assert keys == ["backlog", "dead-job", "stale"]

    posted = []
    hook = httpx.Client(transport=httpx.MockTransport(lambda req: posted.append(req) or httpx.Response(200)))
    with conn.transaction():
        assert deliver_pending(conn, "https://hooks.example.com/x", client=hook) == 3
    assert len(posted) == 3
    assert conn.execute("SELECT count(*) AS n FROM alerts WHERE NOT delivered").fetchone()["n"] == 0


def test_docker_healthcheck_reads_heartbeat_file(tmp_path, monkeypatch):
    hb = tmp_path / "hb"
    monkeypatch.setenv("HEARTBEAT_FILE", str(hb))
    monkeypatch.setenv("HEARTBEAT_SECONDS", "1")
    assert main(["healthcheck"]) == 1  # missing
    hb.touch()
    assert main(["healthcheck"]) == 0
    old = time.time() - 60
    os.utime(hb, (old, old))
    assert main(["healthcheck"]) == 1  # stale
