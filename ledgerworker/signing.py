"""Webhook signature verification.

* ``sign`` / ``verify`` implement the Stripe scheme (HMAC-SHA256 over
  ``"{timestamp}.{raw_body}"``, header ``t=...,v1=...``). The same scheme is
  used for our own lead-intake webhook so there is one code path.
* ``verify_twilio`` implements Twilio's real request validation
  (HMAC-SHA1, base64, over URL + sorted POST params). Twilio does not offer
  SHA-256 signing for inbound SMS webhooks, so we verify what it sends.

Always verify against the *raw* request bytes, never re-serialized JSON.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import time
from collections.abc import Mapping


class SignatureError(Exception):
    """Raised for any signature problem. Callers return 400/403, never 500."""


def compute(secret: str, timestamp: int, body: bytes) -> str:
    signed = str(timestamp).encode() + b"." + body
    return hmac.new(secret.encode(), signed, hashlib.sha256).hexdigest()


def sign(secret: str, body: bytes, timestamp: int | None = None) -> str:
    ts = int(time.time()) if timestamp is None else timestamp
    return f"t={ts},v1={compute(secret, ts, body)}"


def _parse(header: str) -> tuple[int, list[str]]:
    timestamp: int | None = None
    signatures: list[str] = []
    for part in header.split(","):
        key, sep, value = part.strip().partition("=")
        if not sep:
            continue
        if key == "t":
            try:
                timestamp = int(value)
            except ValueError as exc:
                raise SignatureError("bad timestamp") from exc
        elif key == "v1":
            signatures.append(value)
    if timestamp is None or not signatures:
        raise SignatureError("malformed signature header")
    return timestamp, signatures


def verify(
    secret: str,
    body: bytes,
    header: str | None,
    *,
    tolerance_s: int = 300,
    now: float | None = None,
) -> int:
    """Return the signed timestamp if valid, else raise SignatureError.

    Several ``v1=`` values are accepted so secrets can be rotated without
    downtime. The timestamp window blocks replay of old captured requests.
    """
    if not header:
        raise SignatureError("missing signature header")
    timestamp, signatures = _parse(header)
    current = time.time() if now is None else now
    if abs(current - timestamp) > tolerance_s:
        raise SignatureError("timestamp outside tolerance")
    expected = compute(secret, timestamp, body)
    if not any(hmac.compare_digest(expected, s) for s in signatures):
        raise SignatureError("signature mismatch")
    return timestamp


def twilio_signature(auth_token: str, url: str, params: Mapping[str, str]) -> str:
    data = url + "".join(f"{k}{params[k]}" for k in sorted(params))
    digest = hmac.new(auth_token.encode(), data.encode(), hashlib.sha1).digest()
    return base64.b64encode(digest).decode()


def verify_twilio(auth_token: str, url: str, params: Mapping[str, str], header: str | None) -> None:
    if not header:
        raise SignatureError("missing X-Twilio-Signature")
    if not hmac.compare_digest(twilio_signature(auth_token, url, params), header):
        raise SignatureError("twilio signature mismatch")
