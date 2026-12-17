"""FAKE providers for local dev, tests and CI. No network, no API keys, no cost.

They behave like the real services in the ways that matter for reliability:
* Same idempotency key -> same stored response, no second side effect
  (Stripe and Resend both do this server-side; we store it in Postgres so it
  survives a worker crash, like the real provider would).
* Fault injection: queue up errors (timeouts, 429 with Retry-After, 400) to
  prove the retry and dead-letter paths.
"""
from __future__ import annotations

import json
import threading
import uuid
from collections import deque
from typing import Any

import psycopg

from .. import db
from . import Adapters


class FakeProvider:
    def __init__(self, database_url: str, provider: str):
        self.provider = provider
        self._url = database_url
        self._local = threading.local()
        self.faults: deque[Exception] = deque()
        self.before_effect = None  # test hook: callable run before the side effect

    def _conn(self) -> psycopg.Connection:
        # Separate autocommit connection: the "provider" must not be rolled
        # back when the worker's own transaction is.
        conn = getattr(self._local, "conn", None)
        if conn is None or conn.closed:
            conn = db.connect(self._url, autocommit=True)
            self._local.conn = conn
        return conn

    def call(self, operation: str, request: dict[str, Any], idempotency_key: str) -> dict[str, Any]:
        if self.faults:
            raise self.faults.popleft()
        if self.before_effect:
            self.before_effect()
        conn = self._conn()
        response = {"id": f"{self.provider}_{uuid.uuid4().hex[:12]}", "status": "accepted"}
        row = conn.execute(
            """
            INSERT INTO fake_provider_calls (idempotency_key, provider, operation, request, response)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (idempotency_key) DO UPDATE SET replays = fake_provider_calls.replays + 1
            RETURNING response, replays
            """,
            (f"{self.provider}:{idempotency_key}", self.provider, operation,
             json.dumps(request), json.dumps(response)),
        ).fetchone()
        return {**row["response"], "replayed": row["replays"] > 0}


class FakeEmail(FakeProvider):
    def __init__(self, database_url: str):
        super().__init__(database_url, "fake_resend")

    def send(self, *, to, subject, text, idempotency_key):
        return self.call("emails.send", {"to": to, "subject": subject, "text": text}, idempotency_key)


class FakeSms(FakeProvider):
    def __init__(self, database_url: str):
        super().__init__(database_url, "fake_twilio")

    def send(self, *, to, body, idempotency_key):
        return self.call("messages.create", {"to": to, "body": body}, idempotency_key)


class FakeCrm(FakeProvider):
    def __init__(self, database_url: str):
        super().__init__(database_url, "fake_crm")

    def upsert_contact(self, *, client_id, contact, idempotency_key):
        return self.call("contacts.upsert", {"client_id": client_id, **contact}, idempotency_key)

    def log_activity(self, *, client_id, activity, idempotency_key):
        return self.call("activities.create", {"client_id": client_id, **activity}, idempotency_key)


def build_fakes(database_url: str) -> Adapters:
    return Adapters(email=FakeEmail(database_url), sms=FakeSms(database_url), crm=FakeCrm(database_url))
