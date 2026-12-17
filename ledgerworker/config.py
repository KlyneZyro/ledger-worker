from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(name: str, default: str | None = None) -> str | None:
    value = os.environ.get(name)
    return value if value not in (None, "") else default


@dataclass(frozen=True)
class Settings:
    database_url: str = field(
        default_factory=lambda: _env("DATABASE_URL", "postgresql://postgres@127.0.0.1:5432/ledger")
    )
    stripe_webhook_secret: str = field(default_factory=lambda: _env("STRIPE_WEBHOOK_SECRET", "whsec_test"))
    leads_webhook_secret: str = field(default_factory=lambda: _env("LEADS_WEBHOOK_SECRET", "leads_test"))
    twilio_auth_token: str = field(default_factory=lambda: _env("TWILIO_AUTH_TOKEN", "twilio_test"))
    public_base_url: str = field(default_factory=lambda: _env("PUBLIC_BASE_URL", "http://testserver"))
    signature_tolerance_s: int = field(default_factory=lambda: int(_env("SIGNATURE_TOLERANCE_S", "300")))
    lease_seconds: int = field(default_factory=lambda: int(_env("LEASE_SECONDS", "60")))
    heartbeat_seconds: float = field(default_factory=lambda: float(_env("HEARTBEAT_SECONDS", "10")))
    heartbeat_file: str | None = field(default_factory=lambda: _env("HEARTBEAT_FILE"))
    alert_webhook_url: str | None = field(default_factory=lambda: _env("ALERT_WEBHOOK_URL"))
    # "fake" (default, free, no network) or "live" (needs API keys; see adapters/live.py)
    adapters: str = field(default_factory=lambda: _env("ADAPTERS", "fake"))


def get_settings() -> Settings:
    return Settings()
