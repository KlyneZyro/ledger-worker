"""HTTP API: inbound webhooks + health. Webhook handlers do the minimum
inside the request (verify, dedupe, enqueue, all in one transaction) and
return 200 fast; the real work happens in workers."""
from __future__ import annotations

import json
from contextlib import asynccontextmanager
from typing import Any
from xml.sax.saxutils import escape

from fastapi import FastAPI, HTTPException, Request, Response
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from . import ledger, sms_optout
from .config import Settings, get_settings
from .db import migrate
from .signing import SignatureError, verify, verify_twilio


def _record_event(conn, provider: str, event_id: str, event_type: str, payload: Any) -> bool:
    row = conn.execute(
        """INSERT INTO webhook_events (provider, event_id, event_type, payload)
           VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING RETURNING 1""",
        (provider, event_id, event_type, json.dumps(payload)),
    ).fetchone()
    return row is not None


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    pool = ConnectionPool(
        settings.database_url, min_size=1, max_size=10, open=False,
        kwargs={"row_factory": dict_row, "autocommit": True, "options": "-c search_path=ledger"},
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        migrate(settings.database_url)
        pool.open(wait=True)
        yield
        pool.close()

    app = FastAPI(title="ledger-worker", lifespan=lifespan)

    @app.post("/webhooks/stripe")
    async def stripe_webhook(request: Request):
        body = await request.body()
        try:
            verify(settings.stripe_webhook_secret, body, request.headers.get("Stripe-Signature"),
                   tolerance_s=settings.signature_tolerance_s)
            event = json.loads(body)
            event_id, etype = event["id"], event["type"]
        except (SignatureError, ValueError, KeyError) as exc:
            raise HTTPException(400, f"rejected: {exc}") from exc
        obj = (event.get("data") or {}).get("object") or {}
        client_id = (obj.get("metadata") or {}).get("client_id", "default")
        with pool.connection() as conn, conn.transaction():
            new = _record_event(conn, "stripe", event_id, etype, event)
            if new:
                ledger.enqueue(conn, idempotency_key=f"stripe:{event_id}", client_id=client_id,
                               kind="stripe_event", payload=event)
        # 200 for duplicates too: Stripe stops retrying, and nothing runs twice.
        return {"received": True, "duplicate": not new}

    @app.post("/webhooks/leads")
    async def lead_webhook(request: Request):
        body = await request.body()
        try:
            verify(settings.leads_webhook_secret, body, request.headers.get("X-Signature"),
                   tolerance_s=settings.signature_tolerance_s)
        except SignatureError as exc:
            raise HTTPException(400, f"rejected: {exc}") from exc
        idem = request.headers.get("Idempotency-Key")
        if not idem or len(idem) > 200:
            raise HTTPException(400, "Idempotency-Key header required")
        try:
            data = json.loads(body)
            client_id, lead = str(data["client_id"]), dict(data["lead"])
        except (ValueError, KeyError, TypeError) as exc:
            raise HTTPException(422, "body must be {client_id, lead}") from exc
        with pool.connection() as conn, conn.transaction():
            new = _record_event(conn, "leads", f"{client_id}:{idem}", "lead.created", data)
            job_id, _ = ledger.enqueue(conn, idempotency_key=f"lead:{client_id}:{idem}",
                                       client_id=client_id, kind="lead_intake", payload={"lead": lead})
        return Response(json.dumps({"job_id": job_id, "duplicate": not new}),
                         status_code=202 if new else 200, media_type="application/json")

    @app.post("/webhooks/twilio/sms")
    async def twilio_inbound(request: Request):
        form = await request.form()
        params = {k: str(v) for k, v in form.items()}
        url = settings.public_base_url.rstrip("/") + request.url.path
        try:
            verify_twilio(settings.twilio_auth_token, url, params, request.headers.get("X-Twilio-Signature"))
        except SignatureError as exc:
            raise HTTPException(403, str(exc)) from exc
        sid, sender = params.get("MessageSid", ""), params.get("From", "")
        reply = None
        with pool.connection() as conn, conn.transaction():
            if _record_event(conn, "twilio", sid, "sms.inbound", params):
                action, reply = sms_optout.handle_inbound(conn, sender, params.get("Body", ""))
                if action in ("opted_out", "opted_in"):
                    ledger.enqueue(conn, idempotency_key=f"twilio:{sid}:crm",
                                   client_id=params.get("To", "default"), kind="crm_activity",
                                   payload={"activity": {"type": f"sms_{action}", "phone": sender}})
        twiml = "<Response>" + (f"<Message>{escape(reply)}</Message>" if reply else "") + "</Response>"
        return Response(f'<?xml version="1.0" encoding="UTF-8"?>{twiml}', media_type="application/xml")

    @app.get("/healthz")
    def healthz():
        return {"ok": True}

    @app.get("/readyz")
    def readyz():
        try:
            with pool.connection(timeout=2) as conn:
                conn.execute("SELECT 1 FROM jobs LIMIT 1")
        except Exception as exc:
            raise HTTPException(503, f"database not ready: {type(exc).__name__}") from exc
        return {"ok": True}

    @app.get("/status")
    def status(stale_after_s: int = 60):
        with pool.connection() as conn:
            workers = conn.execute(
                """SELECT worker_id, hostname, pid, current_job_id, jobs_done,
                          EXTRACT(EPOCH FROM now() - last_seen)::float AS seconds_since_heartbeat
                   FROM worker_heartbeats ORDER BY worker_id"""
            ).fetchall()
            alerts = conn.execute("SELECT count(*) AS n FROM alerts WHERE NOT delivered").fetchone()["n"]
            queue = ledger.stats(conn)
        for w in workers:
            w["stale"] = w["seconds_since_heartbeat"] > stale_after_s
        return {"queue": queue, "workers": workers, "undelivered_alerts": alerts,
                "healthy": bool(workers) and not any(w["stale"] for w in workers)}

    return app
