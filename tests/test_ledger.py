"""Exactly-once building blocks: idempotent enqueue, duplicate webhook
delivery, SKIP LOCKED claiming and the one-worker-per-client lock."""
import threading
import time
from collections import defaultdict

from ledgerworker import ledger
from ledgerworker.handlers import REGISTRY

from .conftest import drain, provider_calls, stripe_event, stripe_post


def test_enqueue_same_key_twice_creates_one_job(conn):
    with conn.transaction():
        a = ledger.enqueue(conn, idempotency_key="k1", client_id="c", kind="send_email", payload={})
        b = ledger.enqueue(conn, idempotency_key="k1", client_id="c", kind="send_email", payload={})
    assert a == (a[0], True) and b == (a[0], False)
    assert conn.execute("SELECT count(*) AS n FROM jobs").fetchone()["n"] == 1


def test_duplicate_stripe_delivery_processed_once(client, settings, conn, make_worker):
    event = stripe_event("evt_dup", "charge.refunded",
                         {"id": "ch_1", "payment_intent": "pi_1", "amount": 5000,
                          "amount_refunded": 5000, "refunded": True,
                          "billing_details": {"email": "a@example.com"}})
    responses = [stripe_post(client, settings, event) for _ in range(3)]
    assert [r.json()["duplicate"] for r in responses] == [False, True, True]
    assert all(r.status_code == 200 for r in responses)

    worker = make_worker()
    drain(worker)
    # Redelivery after processing is still a no-op.
    assert stripe_post(client, settings, event).json()["duplicate"] is True
    drain(worker)

    assert conn.execute("SELECT count(*) AS n FROM webhook_events").fetchone()["n"] == 1
    assert conn.execute("SELECT count(*) AS n FROM jobs WHERE kind='stripe_event'").fetchone()["n"] == 1
    pay = conn.execute("SELECT * FROM payments").fetchone()
    assert pay["amount_refunded"] == 5000 and pay["status"] == "refunded"
    assert len(provider_calls(conn, "fake_resend")) == 1  # one refund email
    assert len(provider_calls(conn, "fake_crm")) == 1


def test_duplicate_lead_with_same_idempotency_key(client, settings, conn, make_worker):
    import json

    from ledgerworker import signing
    body = json.dumps({"client_id": "acme", "lead": {"name": "Ana", "email": "ana@example.com",
                                                      "phone": "+15551230000"}}).encode()

    def post():
        return client.post("/webhooks/leads", content=body, headers={
            "X-Signature": signing.sign(settings.leads_webhook_secret, body), "Idempotency-Key": "form-77"})

    first, second = post(), post()
    assert (first.status_code, second.status_code) == (202, 200)
    assert first.json()["job_id"] == second.json()["job_id"]
    drain(make_worker())
    kinds = [r["kind"] for r in conn.execute("SELECT kind FROM jobs ORDER BY id").fetchall()]
    assert kinds == ["lead_intake", "crm_upsert", "send_email", "send_sms"]
    assert len(provider_calls(conn)) == 3
    assert conn.execute("SELECT count(*) AS n FROM jobs WHERE status <> 'done'").fetchone()["n"] == 0


def test_lead_requires_signature_and_key(client, settings):
    assert client.post("/webhooks/leads", content=b"{}").status_code == 400
    from ledgerworker import signing
    sig = signing.sign(settings.leads_webhook_secret, b"{}")
    r = client.post("/webhooks/leads", content=b"{}", headers={"X-Signature": sig})
    assert r.status_code == 400 and "Idempotency-Key" in r.text


def test_one_worker_per_client_lock(conn, make_worker):
    with conn.transaction():
        ledger.enqueue(conn, idempotency_key="x1", client_id="client-x", kind="send_email", payload={})
        ledger.enqueue(conn, idempotency_key="x2", client_id="client-x", kind="send_email", payload={})
        ledger.enqueue(conn, idempotency_key="y1", client_id="client-y", kind="send_email", payload={})
    a, b = make_worker(worker_id="A"), make_worker(worker_id="B")
    job_a = ledger.claim(a.conn, "A", lease_seconds=30)
    job_b = ledger.claim(b.conn, "B", lease_seconds=30)
    assert job_a.client_id == "client-x"
    assert job_b.client_id == "client-y"  # x2 is skipped: client-x is busy
    ledger.release_client(a.conn, "client-x")
    ledger.release_client(b.conn, "client-y")
    c = make_worker(worker_id="C")
    nxt = ledger.claim(c.conn, "C", lease_seconds=30)
    # x1 is still 'running' with a live lease, so the next claimable job is x2.
    assert nxt.idempotency_key == "x2"


def test_concurrent_workers_exactly_once_and_never_parallel_per_client(conn, make_worker, monkeypatch):
    clients = [f"client-{i}" for i in range(5)]
    with conn.transaction():
        for n in range(60):
            ledger.enqueue(conn, idempotency_key=f"job-{n}", client_id=clients[n % 5], kind="probe")

    running: dict[str, int] = defaultdict(int)
    max_parallel: dict[str, int] = defaultdict(int)
    executions: dict[str, int] = defaultdict(int)
    guard = threading.Lock()

    def probe(ctx, job):
        with guard:
            running[job.client_id] += 1
            max_parallel[job.client_id] = max(max_parallel[job.client_id], running[job.client_id])
            executions[job.idempotency_key] += 1
        time.sleep(0.005)
        with guard:
            running[job.client_id] -= 1
        return {}

    monkeypatch.setitem(REGISTRY, "probe", probe)
    workers = [make_worker(worker_id=f"W{i}") for i in range(4)]
    threads = [threading.Thread(target=drain, args=(w, 1000)) for w in workers]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)

    assert len(executions) == 60 and set(executions.values()) == {1}
    assert max(max_parallel.values()) == 1
    assert conn.execute("SELECT count(*) AS n FROM jobs WHERE status='done'").fetchone()["n"] == 60
    assert sum(w.jobs_done for w in workers) == 60
    assert len({w.worker_id for w in workers if w.jobs_done}) > 1  # work was actually shared
