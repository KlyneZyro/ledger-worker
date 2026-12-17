"""Fire signed sample webhooks at a running stack and wait for the workers
to drain the queue. Used by the CI smoke test and for local demos.

    python scripts/send_test_webhooks.py --base-url http://localhost:8000
"""
from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import sys
import time
import uuid

import httpx


def sign(secret: str, body: bytes) -> str:
    ts = int(time.time())
    mac = hmac.new(secret.encode(), f"{ts}.".encode() + body, hashlib.sha256).hexdigest()
    return f"t={ts},v1={mac}"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://localhost:8000")
    args = ap.parse_args()
    stripe_secret = os.environ.get("STRIPE_WEBHOOK_SECRET", "whsec_test")
    leads_secret = os.environ.get("LEADS_WEBHOOK_SECRET", "leads_test")
    run = uuid.uuid4().hex[:8]
    c = httpx.Client(base_url=args.base_url, timeout=10)

    lead = json.dumps({"client_id": "acme", "lead": {"name": "Demo", "email": "demo@example.com",
                                                     "phone": "+15550100100"}}).encode()
    for _ in range(2):  # second post is a duplicate delivery
        r = c.post("/webhooks/leads", content=lead,
                   headers={"X-Signature": sign(leads_secret, lead), "Idempotency-Key": f"demo-{run}"})
        print("lead", r.status_code, r.json())

    now = int(time.time())
    events = [
        {"id": f"evt_{run}_pay", "type": "payment_intent.succeeded", "created": now,
         "data": {"object": {"id": f"pi_{run}", "amount": 4900, "amount_received": 4900,
                             "metadata": {"client_id": "acme"}}}},
        {"id": f"evt_{run}_ref", "type": "charge.refunded", "created": now + 1,
         "data": {"object": {"id": f"ch_{run}", "payment_intent": f"pi_{run}", "amount": 4900,
                             "amount_refunded": 4900, "refunded": True, "metadata": {"client_id": "acme"}}}},
    ]
    for event in events + events[-1:]:  # refund delivered twice
        body = json.dumps(event).encode()
        r = c.post("/webhooks/stripe", content=body, headers={"Stripe-Signature": sign(stripe_secret, body)})
        print("stripe", event["type"], r.status_code, r.json())

    bad = c.post("/webhooks/stripe", content=b"{}", headers={"Stripe-Signature": "t=1,v1=00"})
    print("forged stripe request ->", bad.status_code)

    deadline = time.time() + 60
    while time.time() < deadline:
        status = c.get("/status").json()
        by = status["queue"]["by_status"]
        if not by.get("pending") and not by.get("running"):
            print("queue drained:", by, "| workers:", len(status["workers"]))
            return 0 if bad.status_code == 400 and not by.get("dead") else 1
        time.sleep(1)
    print("queue did not drain:", status, file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
