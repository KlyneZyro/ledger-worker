from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import psycopg

from ..adapters import Adapters
from ..errors import PermanentError
from ..ledger import Job
from . import leads, stripe_events


@dataclass
class Context:
    conn: psycopg.Connection
    adapters: Adapters


Handler = Callable[[Context, Job], dict[str, Any]]

REGISTRY: dict[str, Handler] = {
    "lead_intake": leads.lead_intake,
    "crm_upsert": leads.crm_upsert,
    "crm_activity": leads.crm_activity,
    "send_email": leads.send_email,
    "send_sms": leads.send_sms,
    "stripe_event": stripe_events.handle,
}


def dispatch(ctx: Context, job: Job) -> dict[str, Any]:
    handler = REGISTRY.get(job.kind)
    if handler is None:
        raise PermanentError(f"no handler for job kind {job.kind!r}")
    return handler(ctx, job)
