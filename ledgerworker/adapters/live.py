"""LIVE adapters: real HTTP calls. NOT used by the tests or CI and not run
against the real services in this sample; shown so the wiring is concrete.
Each needs an account/API key (Resend and Twilio have paid tiers: ask the
client before enabling). Only the HTTP retry behaviour is unit-tested, via
httpx.MockTransport.
"""
from __future__ import annotations

import os
from typing import Any

import httpx

from ..retry import request_with_retry
from . import Adapters


class ResendEmail:
    """Resend honours an Idempotency-Key header, so a retried send after a
    crash returns the original email instead of sending a second one."""

    def __init__(self, api_key: str, sender: str, client: httpx.Client | None = None):
        self.sender = sender
        self.client = client or httpx.Client(
            base_url="https://api.resend.com",
            headers={"Authorization": f"Bearer {api_key}"},
            timeout=10,
        )

    def send(self, *, to, subject, text, idempotency_key) -> dict[str, Any]:
        resp = request_with_retry(
            self.client, "POST", "/emails",
            json={"from": self.sender, "to": [to], "subject": subject, "text": text},
            headers={"Idempotency-Key": idempotency_key[:256]},
        )
        return resp.json()


class TwilioSms:
    """Twilio's Messages API has no idempotency key. The ledger guarantees we
    call it once per job attempt that reaches this line; the only duplicate
    window is a crash after Twilio accepted the message but before our commit.
    See README "Known limits" for how that window is narrowed."""

    def __init__(self, account_sid: str, auth_token: str, messaging_service_sid: str,
                 client: httpx.Client | None = None):
        self.messaging_service_sid = messaging_service_sid
        self.client = client or httpx.Client(
            base_url=f"https://api.twilio.com/2010-04-01/Accounts/{account_sid}",
            auth=(account_sid, auth_token),
            timeout=10,
        )

    def send(self, *, to, body, idempotency_key) -> dict[str, Any]:
        resp = request_with_retry(
            self.client, "POST", "/Messages.json",
            data={"To": to, "MessagingServiceSid": self.messaging_service_sid, "Body": body},
        )
        return {"id": resp.json().get("sid"), "status": resp.json().get("status")}


class GenericCrm:
    """Placeholder REST CRM client (HubSpot, GoHighLevel, etc. differ in
    paths). Sends Idempotency-Key where the CRM supports it; otherwise the
    upsert is keyed on email/phone so repeating it is harmless."""

    def __init__(self, base_url: str, api_key: str, client: httpx.Client | None = None):
        self.client = client or httpx.Client(
            base_url=base_url, headers={"Authorization": f"Bearer {api_key}"}, timeout=10
        )

    def upsert_contact(self, *, client_id, contact, idempotency_key):
        return request_with_retry(self.client, "PUT", "/contacts",
                                  json={"client_id": client_id, **contact},
                                  headers={"Idempotency-Key": idempotency_key}).json()

    def log_activity(self, *, client_id, activity, idempotency_key):
        return request_with_retry(self.client, "POST", "/activities",
                                  json={"client_id": client_id, **activity},
                                  headers={"Idempotency-Key": idempotency_key}).json()


def build_live() -> Adapters:
    env = os.environ
    return Adapters(
        email=ResendEmail(env["RESEND_API_KEY"], env["EMAIL_FROM"]),
        sms=TwilioSms(env["TWILIO_ACCOUNT_SID"], env["TWILIO_AUTH_TOKEN"], env["TWILIO_MESSAGING_SERVICE_SID"]),
        crm=GenericCrm(env["CRM_BASE_URL"], env["CRM_API_KEY"]),
    )
