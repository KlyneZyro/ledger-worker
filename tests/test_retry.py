"""Retries, backoff, 429 Retry-After and dead-lettering."""
import email.utils
import time

import httpx
import pytest

from ledgerworker import ledger
from ledgerworker.adapters.live import ResendEmail
from ledgerworker.errors import PermanentError, RateLimited, RetryableError
from ledgerworker.retry import backoff_seconds, parse_retry_after, request_with_retry


def test_backoff_grows_with_jitter_and_cap():
    assert backoff_seconds(1, rng=lambda: 0) == 1.0 and backoff_seconds(1, rng=lambda: 1) == 2.0
    assert backoff_seconds(5, rng=lambda: 1) == 32.0
    assert backoff_seconds(30, rng=lambda: 1) == 600.0
    assert 300 <= backoff_seconds(30) <= 600


def test_parse_retry_after_seconds_and_http_date():
    now = time.time()
    assert parse_retry_after("120") == 120.0
    future = email.utils.formatdate(now + 90, usegmt=True)
    assert 88 <= parse_retry_after(future, now=now) <= 91
    assert parse_retry_after(email.utils.formatdate(now - 50, usegmt=True), now=now) == 0.0
    assert parse_retry_after("soon") is None and parse_retry_after(None) is None


def scripted(*responses):
    calls = []
    queue = list(responses)

    def handler(request):
        calls.append(request)
        item = queue.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    return httpx.Client(transport=httpx.MockTransport(handler), base_url="https://api.test"), calls


def test_429_with_short_retry_after_waits_exactly_that_long():
    client, calls = scripted(httpx.Response(429, headers={"Retry-After": "2"}), httpx.Response(200, json={}))
    slept = []
    resp = request_with_retry(client, "POST", "/x", sleep=slept.append)
    assert resp.status_code == 200 and len(calls) == 2 and slept == [2.0]


def test_429_with_long_retry_after_hands_back_to_ledger():
    client, calls = scripted(httpx.Response(429, headers={"Retry-After": "120"}))
    with pytest.raises(RateLimited) as exc:
        request_with_retry(client, "POST", "/x", sleep=lambda s: pytest.fail("must not sleep"))
    assert exc.value.retry_after == 120 and len(calls) == 1


def test_4xx_is_permanent_and_not_retried():
    client, calls = scripted(httpx.Response(400, text="bad phone number"))
    with pytest.raises(PermanentError, match="400"):
        request_with_retry(client, "POST", "/x", sleep=lambda s: None)
    assert len(calls) == 1


def test_5xx_and_network_errors_retry_then_give_up():
    client, calls = scripted(httpx.ConnectError("boom"), *[httpx.Response(503)] * 3)
    slept = []
    with pytest.raises(RetryableError):
        request_with_retry(client, "GET", "/x", max_attempts=4, sleep=slept.append, rng=lambda: 1)
    assert len(calls) == 4 and len(slept) == 3


def test_live_resend_adapter_sends_idempotency_key_and_respects_429(monkeypatch):
    client, calls = scripted(httpx.Response(429, headers={"Retry-After": "1"}),
                             httpx.Response(200, json={"id": "email_123"}))
    slept = []
    monkeypatch.setattr("ledgerworker.retry.time.sleep", slept.append)
    out = ResendEmail("re_test", "from@example.com", client=client).send(
        to="a@example.com", subject="s", text="t", idempotency_key="lead:acme:1:email")
    assert slept == [1.0]
    assert out == {"id": "email_123"}
    assert [c.headers["Idempotency-Key"] for c in calls] == ["lead:acme:1:email"] * 2


# ----- ledger-level retry behaviour -----

def make_job(conn, key="r1", max_attempts=8):
    with conn.transaction():
        ledger.enqueue(conn, idempotency_key=key, client_id="acme", kind="send_email", max_attempts=max_attempts,
                       payload={"to": "a@example.com", "subject": "s", "text": "t"})


def row(conn, key="r1"):
    return conn.execute(
        """SELECT *, EXTRACT(EPOCH FROM run_after - now())::float AS wait_s
           FROM jobs WHERE idempotency_key = %s""", (key,)).fetchone()


def test_rate_limited_job_rescheduled_for_retry_after(conn, make_worker):
    make_job(conn)
    w = make_worker()
    w.adapters.email.faults.append(RateLimited(30))
    assert w.run_once()
    r = row(conn)
    assert r["status"] == "pending" and 29 <= r["wait_s"] <= 30.5 and "RateLimited" in r["last_error"]
    assert not w.run_once()  # not runnable yet: the worker moves on, it does not block


def test_transient_error_backs_off_then_succeeds(conn, make_worker):
    make_job(conn)
    w = make_worker()
    w.adapters.email.faults.append(RetryableError("timeout"))
    w.run_once()
    r = row(conn)
    assert r["status"] == "pending" and 0.5 <= r["wait_s"] <= 2.1
    conn.execute("UPDATE jobs SET run_after = now()")  # fast-forward the clock
    assert w.run_once()
    r = row(conn)
    assert r["status"] == "done" and r["attempts"] == 2 and r["last_error"] is None


def test_job_goes_dead_after_max_attempts_and_alerts(conn, make_worker):
    make_job(conn, max_attempts=2)
    w = make_worker()
    w.adapters.email.faults.extend([RetryableError("down"), RetryableError("still down")])
    w.run_once()
    conn.execute("UPDATE jobs SET run_after = now()")
    w.run_once()
    assert row(conn)["status"] == "dead"
    alert = conn.execute("SELECT * FROM alerts").fetchone()
    assert alert["dedupe_key"] == "dead-job:1" and "still down" in alert["message"]


def test_permanent_error_goes_dead_immediately(conn, make_worker):
    make_job(conn)
    w = make_worker()
    w.adapters.email.faults.append(PermanentError("400 invalid address"))
    w.run_once()
    r = row(conn)
    assert r["status"] == "dead" and r["attempts"] == 1
    assert conn.execute("SELECT count(*) AS n FROM alerts").fetchone()["n"] == 1


def test_unknown_job_kind_is_dead_not_retried_forever(conn, make_worker):
    with conn.transaction():
        ledger.enqueue(conn, idempotency_key="weird", client_id="acme", kind="does_not_exist")
    make_worker().run_once()
    assert row(conn, "weird")["status"] == "dead"
