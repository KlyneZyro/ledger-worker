"""Provider adapters. Handlers only see these interfaces, so swapping the
fake implementations for live ones is a config change (ADAPTERS=live)."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol


class EmailSender(Protocol):
    def send(self, *, to: str, subject: str, text: str, idempotency_key: str) -> dict[str, Any]: ...


class SmsSender(Protocol):
    def send(self, *, to: str, body: str, idempotency_key: str) -> dict[str, Any]: ...


class CrmClient(Protocol):
    def upsert_contact(self, *, client_id: str, contact: dict[str, Any], idempotency_key: str) -> dict[str, Any]: ...

    def log_activity(self, *, client_id: str, activity: dict[str, Any], idempotency_key: str) -> dict[str, Any]: ...


@dataclass
class Adapters:
    email: EmailSender
    sms: SmsSender
    crm: CrmClient
