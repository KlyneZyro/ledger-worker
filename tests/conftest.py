from __future__ import annotations

import json
import os
import time
from dataclasses import replace

import pytest
from fastapi.testclient import TestClient

from ledgerworker import db, signing
from ledgerworker.adapters.fakes import build_fakes
from ledgerworker.api import create_app
from ledgerworker.config import Settings
from ledgerworker.worker import Worker

DATABASE_URL = os.environ.get("TEST_DATABASE_URL", "postgresql://postgres@127.0.0.1:5432/ledger_test")
TABLES = "webhook_events, jobs, sms_opt_outs, payments, subscriptions, worker_heartbeats, alerts, fake_provider_calls"


@pytest.fixture(scope="session", autouse=True)
def _schema():
    db.migrate(DATABASE_URL)


@pytest.fixture(autouse=True)
def _clean():
    with db.connect(DATABASE_URL, autocommit=True) as conn:
        conn.execute(f"TRUNCATE {TABLES} RESTART IDENTITY")
    yield


@pytest.fixture
def settings() -> Settings:
    return replace(Settings(), database_url=DATABASE_URL, lease_seconds=2, heartbeat_seconds=0.2,
                   public_base_url="http://testserver", adapters="fake")


@pytest.fixture
def conn():
    c = db.connect(DATABASE_URL, autocommit=True)
    yield c
    c.close()


@pytest.fixture
def make_worker(settings):
    made: list[Worker] = []

    def factory(**kw) -> Worker:
        w = Worker(settings, adapters=kw.pop("adapters", None) or build_fakes(DATABASE_URL), **kw)
        made.append(w)
        return w

    yield factory
    for w in made:
        if not w.conn.closed:
            w.conn.close()


def drain(worker: Worker, limit: int = 100) -> int:
    n = 0
    while n < limit and worker.run_once():
        n += 1
    return n


@pytest.fixture
def client(settings):
    with TestClient(create_app(settings)) as c:
        yield c


def stripe_post(client, settings, event: dict, *, secret=None, timestamp=None):
    body = json.dumps(event).encode()
    header = signing.sign(secret or settings.stripe_webhook_secret, body, timestamp)
    return client.post("/webhooks/stripe", content=body,
                       headers={"Stripe-Signature": header, "Content-Type": "application/json"})


def stripe_event(event_id: str, etype: str, obj: dict, *, created: int | None = None, client_id="acme"):
    obj = {**obj, "metadata": {"client_id": client_id, **obj.get("metadata", {})}}
    return {"id": event_id, "object": "event", "type": etype,
            "created": created or int(time.time()), "data": {"object": obj}}


def provider_calls(conn, provider: str | None = None) -> list[dict]:
    sql = "SELECT * FROM fake_provider_calls"
    rows = conn.execute(sql + (" WHERE provider = %s" if provider else "") + " ORDER BY created_at",
                        (provider,) if provider else ()).fetchall()
    return rows
