"""Lead follow-up: CRM upsert, email, SMS. Every outbound call carries the
job's idempotency key, so a retry after a crash cannot double-send where the
provider supports keys (Resend, Stripe, most CRMs)."""
from __future__ import annotations

from typing import TYPE_CHECKING, Any

from .. import ledger, sms_optout
from ..errors import PermanentError

if TYPE_CHECKING:
    from ..ledger import Job
    from . import Context


def lead_intake(ctx: Context, job: Job) -> dict[str, Any]:
    lead = job.payload.get("lead") or {}
    if not (lead.get("email") or lead.get("phone")):
        raise PermanentError("lead has neither email nor phone")
    key = job.idempotency_key
    children = [(f"{key}:crm", "crm_upsert", {"contact": lead})]
    if lead.get("email"):
        children.append((f"{key}:email", "send_email", {
            "to": lead["email"],
            "subject": "Thanks for reaching out",
            "text": f"Hi {lead.get('name') or 'there'}, thanks for your enquiry. We'll be in touch today.",
        }))
    if lead.get("phone"):
        children.append((f"{key}:sms", "send_sms", {
            "to": lead["phone"],
            "body": f"Hi {lead.get('name') or 'there'}, thanks for your enquiry! Reply STOP to opt out.",
        }))
    # Children are enqueued in the same transaction that completes this job:
    # either all of them exist and the parent is done, or none and it retries.
    created = [ledger.enqueue(ctx.conn, idempotency_key=k, client_id=job.client_id, kind=kind, payload=p)[1]
               for k, kind, p in children]
    return {"children": len(children), "created": sum(created)}


def crm_upsert(ctx, job):
    return ctx.adapters.crm.upsert_contact(
        client_id=job.client_id, contact=job.payload["contact"], idempotency_key=job.idempotency_key)


def crm_activity(ctx, job):
    return ctx.adapters.crm.log_activity(
        client_id=job.client_id, activity=job.payload["activity"], idempotency_key=job.idempotency_key)


def send_email(ctx, job):
    p = job.payload
    return ctx.adapters.email.send(to=p["to"], subject=p["subject"], text=p["text"],
                                   idempotency_key=job.idempotency_key)


def send_sms(ctx, job):
    p = job.payload
    # Checked at send time, not enqueue time: a STOP that arrives while the
    # job waits in the queue must still win.
    if sms_optout.is_opted_out(ctx.conn, p["to"]):
        return {"suppressed": "opted_out"}
    return ctx.adapters.sms.send(to=p["to"], body=p["body"], idempotency_key=job.idempotency_key)
