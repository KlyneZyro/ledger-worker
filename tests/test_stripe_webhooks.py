"""Stripe webhooks: signature checks, refunds, disputes, cancellations,
out-of-order delivery."""
import time

from .conftest import drain, provider_calls, stripe_event, stripe_post

T0 = int(time.time()) - 100


def payment(conn, pi="pi_1"):
    return conn.execute("SELECT * FROM payments WHERE payment_intent_id = %s", (pi,)).fetchone()


def send(client, settings, worker, *events):
    for e in events:
        assert stripe_post(client, settings, e).status_code == 200
    drain(worker)


def succeeded(created=T0, event_id="evt_ok"):
    return stripe_event(event_id, "payment_intent.succeeded",
                        {"id": "pi_1", "amount": 10000, "amount_received": 10000,
                         "receipt_email": "buyer@example.com"}, created=created)


def refund(event_id, amount_refunded, full, created):
    return stripe_event(event_id, "charge.refunded",
                        {"id": "ch_1", "payment_intent": "pi_1", "amount": 10000,
                         "amount_refunded": amount_refunded, "refunded": full}, created=created)


def test_bad_signature_rejected_and_nothing_stored(client, settings, conn):
    r = stripe_post(client, settings, succeeded(), secret="whsec_wrong")
    assert r.status_code == 400
    old = stripe_post(client, settings, succeeded(), timestamp=int(time.time()) - 3600)
    assert old.status_code == 400 and "tolerance" in old.text
    assert conn.execute("SELECT count(*) AS n FROM webhook_events").fetchone()["n"] == 0
    assert conn.execute("SELECT count(*) AS n FROM jobs").fetchone()["n"] == 0


def test_payment_succeeded_updates_state_crm_and_receipt(client, settings, conn, make_worker):
    send(client, settings, make_worker(), succeeded())
    p = payment(conn)
    assert (p["status"], p["amount"], p["client_id"]) == ("succeeded", 10000, "acme")
    assert len(provider_calls(conn, "fake_crm")) == 1
    assert provider_calls(conn, "fake_resend")[0]["request"]["to"] == "buyer@example.com"


def test_partial_then_full_refund_and_late_partial_does_not_regress(client, settings, conn, make_worker):
    w = make_worker()
    send(client, settings, w, succeeded(), refund("evt_r1", 2500, False, T0 + 10))
    assert (payment(conn)["status"], payment(conn)["amount_refunded"]) == ("partially_refunded", 2500)

    send(client, settings, w, refund("evt_r2", 10000, True, T0 + 20))
    assert (payment(conn)["status"], payment(conn)["amount_refunded"]) == ("refunded", 10000)

    # Stripe does not guarantee order: an older partial-refund event shows up late.
    send(client, settings, w, refund("evt_r0", 1000, False, T0 + 5))
    assert (payment(conn)["status"], payment(conn)["amount_refunded"]) == ("refunded", 10000)


def test_refund_before_payment_event_still_lands(client, settings, conn, make_worker):
    w = make_worker()
    send(client, settings, w, refund("evt_r", 10000, True, T0 + 10), succeeded(created=T0))
    assert payment(conn)["status"] == "refunded"  # older 'succeeded' does not overwrite


def test_dispute_opened_alerts_a_human_then_closes(client, settings, conn, make_worker):
    w = make_worker()
    due = T0 + 7 * 86400
    opened = stripe_event("evt_d1", "charge.dispute.created",
                          {"id": "dp_1", "payment_intent": "pi_1", "status": "needs_response",
                           "reason": "fraudulent", "evidence_details": {"due_by": due}}, created=T0 + 30)
    send(client, settings, w, succeeded(), opened)
    p = payment(conn)
    assert (p["status"], p["dispute_status"]) == ("disputed", "needs_response")
    alert = conn.execute("SELECT * FROM alerts").fetchone()
    assert alert["severity"] == "high" and "dp_1" in alert["message"] and str(due) in alert["message"]

    closed = stripe_event("evt_d2", "charge.dispute.closed",
                          {"id": "dp_1", "payment_intent": "pi_1", "status": "won"}, created=T0 + 40)
    send(client, settings, w, closed)
    assert payment(conn)["dispute_status"] == "won"
    assert conn.execute("SELECT count(*) AS n FROM alerts").fetchone()["n"] == 1


def test_subscription_cancellation_and_stale_update_ignored(client, settings, conn, make_worker):
    w = make_worker()
    deleted = stripe_event("evt_s2", "customer.subscription.deleted",
                           {"id": "sub_1", "status": "canceled"}, created=T0 + 50)
    stale = stripe_event("evt_s1", "customer.subscription.updated",
                         {"id": "sub_1", "status": "active", "cancel_at_period_end": False}, created=T0 + 10)
    send(client, settings, w, deleted, stale)
    sub = conn.execute("SELECT * FROM subscriptions").fetchone()
    assert sub["status"] == "canceled"
    crm = [c["request"]["type"] for c in provider_calls(conn, "fake_crm")]
    assert crm == ["subscription_canceled"]


def test_payment_intent_canceled(client, settings, conn, make_worker):
    canceled = stripe_event("evt_c", "payment_intent.canceled",
                            {"id": "pi_1", "cancellation_reason": "abandoned"}, created=T0)
    send(client, settings, make_worker(), canceled)
    assert payment(conn)["status"] == "canceled"


def test_unhandled_event_type_is_acknowledged_and_ignored(client, settings, conn, make_worker):
    send(client, settings, make_worker(), stripe_event("evt_x", "customer.created", {"id": "cus_1"}))
    job = conn.execute("SELECT status, result FROM jobs").fetchone()
    assert job["status"] == "done" and job["result"] == {"ignored": "customer.created"}
