"""Stripe webhook events -> local payment/subscription state + follow-ups.

Stripe delivers at least once and not in order, so:
* duplicates are stopped earlier (webhook_events PK + job idempotency key);
* status fields only move forward in event time (last_event_created guard);
* refunded amounts only go up (GREATEST), so a late partial-refund event
  cannot undo a later full refund.
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Any

from .. import ledger
from ..alerts import raise_alert

if TYPE_CHECKING:
    from ..ledger import Job
    from . import Context


def _apply_payment(conn, *, pi: str, client_id: str, created: int, status: str | None = None,
                   amount: int | None = None, amount_refunded: int | None = None,
                   dispute_status: str | None = None) -> None:
    conn.execute(
        """
        INSERT INTO payments (payment_intent_id, client_id, status, amount, amount_refunded,
                              dispute_status, last_event_created)
        VALUES (%(pi)s, %(client)s, COALESCE(%(status)s::text, 'unknown'), %(amount)s::bigint,
                COALESCE(%(refunded)s::bigint, 0), %(dispute)s::text, %(created)s::bigint)
        ON CONFLICT (payment_intent_id) DO UPDATE SET
          status = CASE WHEN %(status)s::text IS NOT NULL
                         AND payments.last_event_created <= %(created)s::bigint
                        THEN %(status)s::text ELSE payments.status END,
          amount = COALESCE(payments.amount, EXCLUDED.amount),
          amount_refunded = GREATEST(payments.amount_refunded, EXCLUDED.amount_refunded),
          dispute_status = CASE WHEN %(dispute)s::text IS NOT NULL
                                 AND payments.last_event_created <= %(created)s::bigint
                                THEN %(dispute)s::text ELSE payments.dispute_status END,
          last_event_created = GREATEST(payments.last_event_created, %(created)s::bigint),
          updated_at = now()
        """,
        {"pi": pi, "client": client_id, "status": status, "amount": amount,
         "refunded": amount_refunded, "dispute": dispute_status, "created": created},
    )


def _follow_up(ctx, job, suffix: str, kind: str, payload: dict[str, Any]) -> None:
    ledger.enqueue(ctx.conn, idempotency_key=f"{job.idempotency_key}:{suffix}",
                   client_id=job.client_id, kind=kind, payload=payload)


def handle(ctx: Context, job: Job) -> dict[str, Any]:
    event = job.payload
    etype: str = event["type"]
    obj: dict[str, Any] = event["data"]["object"]
    created: int = event["created"]
    conn, client = ctx.conn, job.client_id

    if etype == "payment_intent.succeeded":
        _apply_payment(conn, pi=obj["id"], client_id=client, created=created,
                       status="succeeded", amount=obj.get("amount_received") or obj.get("amount"))
        _follow_up(ctx, job, "crm", "crm_activity",
                   {"activity": {"type": "payment_succeeded", "payment_intent": obj["id"],
                                 "amount": obj.get("amount_received")}})
        if obj.get("receipt_email"):
            _follow_up(ctx, job, "email", "send_email",
                       {"to": obj["receipt_email"], "subject": "Payment received",
                        "text": "Thanks, your payment went through."})

    elif etype == "payment_intent.canceled":
        _apply_payment(conn, pi=obj["id"], client_id=client, created=created, status="canceled")
        _follow_up(ctx, job, "crm", "crm_activity",
                   {"activity": {"type": "payment_canceled", "payment_intent": obj["id"],
                                 "reason": obj.get("cancellation_reason")}})

    elif etype == "charge.refunded":
        full = bool(obj.get("refunded"))
        _apply_payment(conn, pi=obj["payment_intent"], client_id=client, created=created,
                       status="refunded" if full else "partially_refunded",
                       amount=obj.get("amount"), amount_refunded=obj.get("amount_refunded", 0))
        _follow_up(ctx, job, "crm", "crm_activity",
                   {"activity": {"type": "refund", "payment_intent": obj["payment_intent"],
                                 "amount_refunded": obj.get("amount_refunded"), "full": full}})
        if obj.get("billing_details", {}).get("email"):
            _follow_up(ctx, job, "email", "send_email",
                       {"to": obj["billing_details"]["email"], "subject": "Your refund is on its way",
                        "text": "We've issued your refund. It can take 5-10 days to show."})

    elif etype.startswith("charge.dispute."):
        pi = obj.get("payment_intent")
        _apply_payment(conn, pi=pi, client_id=client, created=created,
                       dispute_status=obj.get("status"),
                       status="disputed" if etype == "charge.dispute.created" else None)
        if etype == "charge.dispute.created":
            due = (obj.get("evidence_details") or {}).get("due_by")
            # Disputes need a human: evidence has a hard deadline.
            raise_alert(conn, f"dispute:{obj['id']}", "high",
                        f"Dispute {obj['id']} opened on {pi} ({obj.get('reason')}); evidence due_by={due}")
        _follow_up(ctx, job, "crm", "crm_activity",
                   {"activity": {"type": etype, "dispute": obj["id"], "status": obj.get("status")}})

    elif etype in ("customer.subscription.deleted", "customer.subscription.updated"):
        conn.execute(
            """
            INSERT INTO subscriptions (subscription_id, client_id, status, cancel_at_period_end,
                                       last_event_created)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (subscription_id) DO UPDATE SET
              status = EXCLUDED.status, cancel_at_period_end = EXCLUDED.cancel_at_period_end,
              last_event_created = EXCLUDED.last_event_created, updated_at = now()
            WHERE subscriptions.last_event_created <= EXCLUDED.last_event_created
            """,
            (obj["id"], client, obj["status"], bool(obj.get("cancel_at_period_end")), created),
        )
        if etype == "customer.subscription.deleted" or obj.get("cancel_at_period_end"):
            _follow_up(ctx, job, "crm", "crm_activity",
                       {"activity": {"type": "subscription_canceled", "subscription": obj["id"],
                                     "at_period_end": bool(obj.get("cancel_at_period_end"))}})
    else:
        return {"ignored": etype}

    return {"handled": etype}
