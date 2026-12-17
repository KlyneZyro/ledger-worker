from __future__ import annotations

from importlib import resources

import psycopg
from psycopg.rows import dict_row


def connect(database_url: str, *, autocommit: bool = False) -> psycopg.Connection:
    """One connection per worker/thread. TCP keepalives let Postgres notice a
    dead worker quickly, which releases its session advisory locks."""
    return psycopg.connect(
        database_url,
        autocommit=autocommit,
        row_factory=dict_row,
        options="-c search_path=ledger",
        keepalives=1,
        keepalives_idle=10,
        keepalives_interval=5,
        keepalives_count=3,
    )


def migrate(database_url: str) -> None:
    sql = resources.files("ledgerworker").joinpath("schema.sql").read_text()
    with psycopg.connect(database_url, autocommit=True) as conn:
        # Serialize concurrent migrations (API + several workers starting at once).
        conn.execute("SELECT pg_advisory_lock(42)")
        try:
            conn.execute(sql)
        finally:
            conn.execute("SELECT pg_advisory_unlock(42)")
