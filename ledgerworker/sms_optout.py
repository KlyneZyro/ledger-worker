"""SMS opt-out (STOP) handling.

Twilio's default Advanced Opt-Out also blocks messages at the platform level
for long codes / toll-free / short codes, but the app must keep its own list:
it stops us from wasting attempts, keeps the CRM honest, and covers any
sender where platform opt-out is not on. Keyword lists follow Twilio's
defaults (matched as the whole message, case-insensitive).
"""
from __future__ import annotations

import re

import psycopg

OPT_OUT = {"STOP", "STOPALL", "UNSUBSCRIBE", "CANCEL", "END", "QUIT", "OPTOUT", "REVOKE"}
OPT_IN = {"START", "YES", "UNSTOP"}
HELP = {"HELP", "INFO"}

HELP_REPLY = "Reply STOP to unsubscribe. Msg & data rates may apply."


def normalize_phone(phone: str) -> str:
    digits = re.sub(r"[^\d+]", "", phone or "")
    if digits and not digits.startswith("+"):
        digits = "+1" + digits if len(digits) == 10 else "+" + digits
    return digits


def keyword(body: str) -> str:
    return re.sub(r"[^A-Z]", "", (body or "").strip().upper())


def handle_inbound(conn: psycopg.Connection, from_number: str, body: str) -> tuple[str, str | None]:
    """Returns (action, reply_text). Runs in the request transaction."""
    phone = normalize_phone(from_number)
    word = keyword(body)
    if word in OPT_OUT:
        conn.execute(
            """INSERT INTO sms_opt_outs (phone, keyword) VALUES (%s, %s)
               ON CONFLICT (phone) DO UPDATE SET keyword = EXCLUDED.keyword, opted_out_at = now()""",
            (phone, word),
        )
        return "opted_out", None  # Twilio sends the carrier-required confirmation itself
    if word in OPT_IN:
        conn.execute("DELETE FROM sms_opt_outs WHERE phone = %s", (phone,))
        return "opted_in", None
    if word in HELP:
        return "help", HELP_REPLY
    return "message", None


def is_opted_out(conn: psycopg.Connection, phone: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sms_opt_outs WHERE phone = %s", (normalize_phone(phone),)
    ).fetchone()
    return row is not None
