"""Twilio inbound SMS: signature check, STOP / START / HELP, and that
opted-out numbers are never texted, even by jobs queued before the STOP."""
from ledgerworker import ledger, signing
from ledgerworker.sms_optout import normalize_phone

from .conftest import drain, provider_calls

URL = "http://testserver/webhooks/twilio/sms"
PHONE = "+15551230000"


def inbound(client, settings, body, sid, sender=PHONE, token=None):
    params = {"MessageSid": sid, "From": sender, "To": "+15559990000", "Body": body}
    sig = signing.twilio_signature(token or settings.twilio_auth_token, URL, params)
    return client.post("/webhooks/twilio/sms", data=params, headers={"X-Twilio-Signature": sig})


def queue_sms(conn, key, to=PHONE):
    with conn.transaction():
        ledger.enqueue(conn, idempotency_key=key, client_id="acme", kind="send_sms",
                       payload={"to": to, "body": "Your appointment is tomorrow"})


def test_stop_suppresses_already_queued_sms(client, settings, conn, make_worker):
    queue_sms(conn, "sms-1")                      # queued before the STOP arrives
    r = inbound(client, settings, "STOP", "SM1")
    assert r.status_code == 200 and "<Message>" not in r.text
    drain(make_worker())
    sms = conn.execute("SELECT result FROM jobs WHERE idempotency_key = 'sms-1'").fetchone()
    assert sms["result"] == {"suppressed": "opted_out"}
    assert provider_calls(conn, "fake_twilio") == []
    assert [c["request"]["type"] for c in provider_calls(conn, "fake_crm")] == ["sms_opted_out"]


def test_stop_variants_and_formatting(client, settings, conn):
    for i, body in enumerate(["stop", " Stop. ", "UNSUBSCRIBE", "quit"]):
        inbound(client, settings, body, f"SMv{i}", sender=f"(555) 000-000{i}")
    assert conn.execute("SELECT count(*) AS n FROM sms_opt_outs").fetchone()["n"] == 4
    assert normalize_phone("(555) 000-0001") == "+15550000001"


def test_non_keyword_message_does_not_opt_out(client, settings, conn):
    inbound(client, settings, "please stop by at 5", "SMn")
    assert conn.execute("SELECT count(*) AS n FROM sms_opt_outs").fetchone()["n"] == 0


def test_start_opts_back_in(client, settings, conn, make_worker):
    inbound(client, settings, "STOP", "SM1")
    inbound(client, settings, "START", "SM2")
    queue_sms(conn, "sms-2")
    drain(make_worker())
    assert len(provider_calls(conn, "fake_twilio")) == 1


def test_help_replies_with_instructions(client, settings):
    r = inbound(client, settings, "help", "SMh")
    assert "<Message>Reply STOP to unsubscribe." in r.text


def test_forged_twilio_request_rejected(client, settings, conn):
    r = inbound(client, settings, "STOP", "SMf", token="not-the-real-token")
    assert r.status_code == 403
    assert conn.execute("SELECT count(*) AS n FROM sms_opt_outs").fetchone()["n"] == 0


def test_duplicate_inbound_delivery_processed_once(client, settings, conn):
    for _ in range(3):
        inbound(client, settings, "STOP", "SMdup")
    assert conn.execute("SELECT count(*) AS n FROM jobs WHERE kind = 'crm_activity'").fetchone()["n"] == 1
