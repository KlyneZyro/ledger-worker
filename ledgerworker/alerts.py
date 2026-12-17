"""Alerts use an outbox: rows are written in the same transaction as the
event that caused them, then delivered by the monitor. dedupe_key stops one
problem from paging someone 500 times."""
from __future__ import annotations

import logging

import httpx
import psycopg

log = logging.getLogger("ledgerworker.alerts")


def raise_alert(conn: psycopg.Connection, dedupe_key: str, severity: str, message: str) -> bool:
    cur = conn.execute(
        """INSERT INTO alerts (dedupe_key, severity, message) VALUES (%s, %s, %s)
           ON CONFLICT (dedupe_key) DO NOTHING""",
        (dedupe_key, severity, message),
    )
    return cur.rowcount == 1


def deliver_pending(conn: psycopg.Connection, webhook_url: str | None,
                    client: httpx.Client | None = None) -> int:
    """Send undelivered alerts to a Slack/Discord-style incoming webhook (free)
    or to the log when none is configured."""
    rows = conn.execute(
        "SELECT id, severity, message FROM alerts WHERE NOT delivered ORDER BY id LIMIT 50 FOR UPDATE SKIP LOCKED"
    ).fetchall()
    sent = 0
    for row in rows:
        text = f"[{row['severity'].upper()}] {row['message']}"
        if webhook_url:
            try:
                (client or httpx).post(webhook_url, json={"text": text, "content": text}, timeout=5)
            except httpx.HTTPError as exc:
                log.warning("alert delivery failed, will retry: %s", exc)
                continue
        else:
            log.warning("ALERT %s", text)
        conn.execute("UPDATE alerts SET delivered = true WHERE id = %s", (row["id"],))
        sent += 1
    return sent
