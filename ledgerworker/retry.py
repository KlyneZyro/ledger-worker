"""Backoff math and an HTTP helper that respects 429 Retry-After."""
from __future__ import annotations

import email.utils
import random
import time
from collections.abc import Callable
from datetime import UTC, datetime

import httpx

from .errors import PermanentError, RateLimited, RetryableError

RETRYABLE_STATUS = {408, 425, 429, 500, 502, 503, 504}


def backoff_seconds(
    attempt: int,
    *,
    base: float = 2.0,
    cap: float = 600.0,
    rng: Callable[[], float] = random.random,
) -> float:
    """Exponential backoff with "equal jitter": between half and all of
    base * 2**(attempt-1), capped. Jitter stops a fleet of workers from
    retrying in lockstep after an outage."""
    ceiling = min(cap, base * (2 ** max(attempt - 1, 0)))
    return ceiling / 2 + rng() * ceiling / 2


def parse_retry_after(value: str | None, *, now: float | None = None) -> float | None:
    """Retry-After is either delta-seconds or an HTTP-date (RFC 9110)."""
    if value is None or not value.strip():
        return None
    value = value.strip()
    if value.isdigit():
        return float(value)
    try:
        when = email.utils.parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    current = datetime.fromtimestamp(time.time() if now is None else now, UTC)
    return max(0.0, (when - current).total_seconds())


def request_with_retry(
    client: httpx.Client,
    method: str,
    url: str,
    *,
    max_attempts: int = 4,
    max_inline_wait: float = 5.0,
    sleep: Callable[[float], None] | None = None,
    rng: Callable[[], float] = random.random,
    **kwargs,
) -> httpx.Response:
    """Short retries happen inline. A long Retry-After is not slept on: we
    raise RateLimited so the ledger reschedules the job and the worker moves
    on to other clients instead of blocking."""
    sleep = sleep or time.sleep
    last_exc: Exception | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            resp = client.request(method, url, **kwargs)
        except httpx.TransportError as exc:  # DNS, connect, read timeout
            last_exc = exc
            if attempt == max_attempts:
                break
            sleep(backoff_seconds(attempt, base=0.5, cap=max_inline_wait, rng=rng))
            continue

        if resp.status_code < 400:
            return resp
        if resp.status_code not in RETRYABLE_STATUS:
            raise PermanentError(f"{method} {url} -> {resp.status_code}: {resp.text[:200]}")

        retry_after = parse_retry_after(resp.headers.get("Retry-After"))
        if resp.status_code == 429:
            wait = retry_after if retry_after is not None else backoff_seconds(attempt, base=1.0)
            if wait > max_inline_wait or attempt == max_attempts:
                raise RateLimited(wait)
            sleep(wait)
            continue

        last_exc = RetryableError(f"{method} {url} -> {resp.status_code}")
        if attempt == max_attempts:
            break
        sleep(retry_after if retry_after is not None and retry_after <= max_inline_wait
              else backoff_seconds(attempt, base=0.5, cap=max_inline_wait, rng=rng))

    raise RetryableError(str(last_exc)) from last_exc
