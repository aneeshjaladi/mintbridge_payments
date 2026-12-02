"""FX quote service with a mock rate feed.

Rates do a small bounded random walk per currency (state lives in Redis so every API process
sees the same market). A quote locks the cross rate for `quote_ttl_seconds`:
  * Redis key with a TTL  -> fast path, expiry is automatic
  * fx_quotes DB row      -> durable source of truth + FK target for payments
"""

import json
import random
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from mintbridge.config import Settings
from mintbridge.models import FxQuote
from mintbridge.money import BASE_USD_RATES

STEP = 0.0005  # max +/-0.05% per tick
MAX_DRIFT = Decimal("0.03")  # never wander more than 3% from the base rate
_Q = Decimal("0.00000001")


class QuoteInvalid(Exception):
    """Unknown, foreign, or expired quote."""


async def _walk(redis: Redis, ccy: str, rng: random.Random) -> Decimal:
    base = BASE_USD_RATES[ccy]
    raw = await redis.get(f"fx:walk:{ccy}")
    cur = Decimal(raw.decode() if isinstance(raw, bytes) else raw) if raw else base
    nxt = cur * (1 + Decimal(str(round(rng.uniform(-STEP, STEP), 8))))
    lo, hi = base * (1 - MAX_DRIFT), base * (1 + MAX_DRIFT)
    nxt = min(max(nxt, lo), hi).quantize(_Q)
    await redis.set(f"fx:walk:{ccy}", str(nxt))
    return nxt


async def current_rate(
    redis: Redis, from_ccy: str, to_ccy: str, rng: random.Random | None = None
) -> Decimal:
    if from_ccy == to_ccy:
        return Decimal(1)
    rng = rng or random.Random()  # noqa: S311
    usd_from = await _walk(redis, from_ccy, rng)
    usd_to = await _walk(redis, to_ccy, rng)
    return (usd_to / usd_from).quantize(_Q)


async def create_quote(
    session: AsyncSession,
    redis: Redis,
    settings: Settings,
    client_id: uuid.UUID,
    from_ccy: str,
    to_ccy: str,
) -> FxQuote:
    rate = await current_rate(redis, from_ccy, to_ccy)
    now = datetime.now(UTC)
    quote = FxQuote(
        id=uuid.uuid4(),
        client_id=client_id,
        from_currency=from_ccy,
        to_currency=to_ccy,
        rate=rate,
        expires_at=now + timedelta(seconds=settings.quote_ttl_seconds),
    )
    session.add(quote)
    await session.flush()
    await redis.set(
        f"quote:{quote.id}",
        json.dumps(
            {"client_id": str(client_id), "from": from_ccy, "to": to_ccy, "rate": str(rate)}
        ),
        ex=settings.quote_ttl_seconds,
    )
    return quote


@dataclass(frozen=True)
class QuoteInfo:
    from_currency: str
    to_currency: str
    rate: Decimal


async def get_valid_quote(
    session: AsyncSession, redis: Redis, quote_id: uuid.UUID, client_id: uuid.UUID
) -> QuoteInfo:
    """Valid = exists, belongs to the caller, unexpired.
    Fast path: the Redis key (its TTL *is* the expiry). On a miss we fall back to the DB row,
    which is authoritative - Redis may have been flushed or evicted, and a flush must not
    invalidate quotes we promised to honour."""
    cached = await redis.get(f"quote:{quote_id}")
    if cached is not None:
        doc = json.loads(cached)
        if doc["client_id"] != str(client_id):
            raise QuoteInvalid("quote not found")
        return QuoteInfo(doc["from"], doc["to"], Decimal(doc["rate"]))
    quote = await session.get(FxQuote, quote_id)
    if quote is None or quote.client_id != client_id:
        raise QuoteInvalid("quote not found")
    if quote.expires_at <= datetime.now(UTC):
        raise QuoteInvalid("quote expired")
    return QuoteInfo(quote.from_currency, quote.to_currency, quote.rate)
