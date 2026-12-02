"""Small shared infrastructure: DB engine, JSON logging with secret redaction, metrics,
API-key hashing and webhook signatures."""

import hashlib
import hmac
import json
import logging
import re
import secrets
import time
from datetime import UTC, datetime
from typing import Any

from prometheus_client import Counter, Histogram
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from mintbridge.config import Settings

# --------------------------------------------------------------------------- database


def make_engine(settings: Settings) -> AsyncEngine:
    return create_async_engine(
        settings.database_url,
        pool_size=settings.db_pool_size,
        max_overflow=settings.db_max_overflow,
        pool_pre_ping=True,
    )


def make_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False)


# --------------------------------------------------------------------------- logging

_SENSITIVE = re.compile(r"(api[_-]?key|secret|authorization|password|token|signature)", re.I)
_KEY_IN_TEXT = re.compile(r"\bmb_(live|test)_[A-Za-z0-9_\-]{8,}")


def redact(value: Any) -> Any:
    """Recursively mask anything that looks like a secret before it reaches a log line."""
    if isinstance(value, dict):
        return {k: ("***" if _SENSITIVE.search(str(k)) else redact(v)) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [redact(v) for v in value]
    if isinstance(value, str):
        return _KEY_IN_TEXT.sub("mb_***", value)
    return value


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        doc: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "msg": _KEY_IN_TEXT.sub("mb_***", record.getMessage()),
        }
        extra = getattr(record, "ctx", None)
        if extra:
            doc.update(redact(extra))
        if record.exc_info:
            doc["exc"] = _KEY_IN_TEXT.sub("mb_***", self.formatException(record.exc_info))
        return json.dumps(doc, default=str)


def configure_logging(level: str = "INFO") -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)


def log(logger: logging.Logger, msg: str, level: int = logging.INFO, **ctx: Any) -> None:
    logger.log(level, msg, extra={"ctx": ctx})


# --------------------------------------------------------------------------- metrics

HTTP_REQUESTS = Counter("http_requests_total", "HTTP requests", ["method", "route", "status"])
HTTP_LATENCY = Histogram(
    "http_request_duration_seconds",
    "HTTP latency",
    ["method", "route"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5),
)
PAYMENTS_CREATED = Counter("payments_created_total", "Payments created")
IDEMPOTENT_REPLAYS = Counter("idempotent_replays_total", "Requests served from idempotency store")
IDEMPOTENCY_CONFLICTS = Counter("idempotency_conflicts_total", "Same key, different body")
RATE_LIMITED = Counter("rate_limited_total", "Requests rejected by rate limiter")
TRANSITIONS = Counter("payment_transitions_total", "Payment state transitions", ["to_status"])
GATEWAY_CALLS = Counter("gateway_calls_total", "Bank gateway calls", ["outcome"])
SETTLEMENT_RETRIES = Counter("settlement_retries_total", "Settlement retries scheduled")
SETTLEMENT_DLQ = Counter("settlement_dead_lettered_total", "Messages moved to DLQ")
WEBHOOK_DELIVERIES = Counter("webhook_deliveries_total", "Webhook attempts", ["outcome"])

# --------------------------------------------------------------------------- API keys


def generate_api_key() -> tuple[str, str, str]:
    """Returns (plaintext, prefix, sha256_hex). The plaintext is shown once and never stored.
    Keys carry 256 bits of entropy, so a plain SHA-256 is sufficient (no need for bcrypt/argon2,
    which exist to slow down guessing of low-entropy passwords)."""
    plaintext = "mb_live_" + secrets.token_urlsafe(32)
    return plaintext, plaintext[:12], hash_api_key(plaintext)


def hash_api_key(plaintext: str) -> str:
    return hashlib.sha256(plaintext.encode()).hexdigest()


# --------------------------------------------------------------------------- webhook signing


def sign_webhook(secret: str, timestamp: int, body: bytes) -> str:
    """Header value: t=<unix>,v1=<hex hmac-sha256 of '<t>.<body>'>.
    Binding the timestamp into the MAC lets receivers reject replays of old requests."""
    mac = hmac.new(secret.encode(), f"{timestamp}.".encode() + body, hashlib.sha256).hexdigest()
    return f"t={timestamp},v1={mac}"


def verify_webhook(
    secret: str, header: str, body: bytes, tolerance_seconds: int = 300, now: float | None = None
) -> bool:
    """Reference verifier a client would run. Constant-time compare + replay window."""
    try:
        parts = dict(p.split("=", 1) for p in header.split(","))
        ts = int(parts["t"])
        given = parts["v1"]
    except (KeyError, ValueError):
        return False
    current = time.time() if now is None else now
    if abs(current - ts) > tolerance_seconds:
        return False
    expected = sign_webhook(secret, ts, body).split("v1=", 1)[1]
    return hmac.compare_digest(expected, given)
