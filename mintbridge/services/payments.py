"""Idempotent payment creation.

How exactly-once works under 100 concurrent duplicates
------------------------------------------------------
1. Open ONE DB transaction.
2. INSERT the (client_id, key) row ... ON CONFLICT DO NOTHING.
   Postgres makes a second inserter of the same key BLOCK on the unique index until the first
   transaction commits or rolls back.
3. Winner (insert succeeded): validates, creates the payment + audit row, stores the response on
   the idempotency row, commits. Everything or nothing - a crash can't leave a key without a
   payment or a payment without a key.
4. Losers (insert returned nothing, which only happens after the winner committed): read the
   stored row. Same request hash -> replay the saved response. Different hash -> 422.
   If the winner *rolled back* (e.g. validation error), the loser's insert succeeds and it
   becomes the new winner - failures are not memoised.
A Redis copy of the completed response is a fast path that skips the DB for hot replays.
"""

import hashlib
import json
import uuid
from dataclasses import dataclass
from typing import Any

from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from mintbridge.config import Settings
from mintbridge.core import IDEMPOTENCY_CONFLICTS, IDEMPOTENT_REPLAYS, PAYMENTS_CREATED
from mintbridge.errors import ApiError
from mintbridge.models import Account, ApiClient, IdempotencyKey, Payment, PaymentTransition
from mintbridge.money import convert_minor
from mintbridge.schemas import PaymentCreate, PaymentOut
from mintbridge.services.fx import QuoteInvalid, get_valid_quote


@dataclass
class CreateResult:
    status_code: int
    body: dict[str, Any]
    replayed: bool
    payment_id: uuid.UUID | None  # set only when THIS call created the payment (=> publish it)


def request_hash(body: PaymentCreate) -> str:
    canonical = json.dumps(body.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def _cache_key(client_id: uuid.UUID, key: str) -> str:
    return f"idem:{client_id}:{key}"


def _replay(stored_hash: str, req_hash: str, status: int, body: dict[str, Any]) -> CreateResult:
    if stored_hash != req_hash:
        IDEMPOTENCY_CONFLICTS.inc()
        raise ApiError(
            422,
            "idempotency_key_reuse",
            "Idempotency-Key was already used with a different request body",
        )
    IDEMPOTENT_REPLAYS.inc()
    return CreateResult(status, body, replayed=True, payment_id=None)


async def create_payment(
    session_factory: async_sessionmaker[AsyncSession],
    redis: Redis,
    settings: Settings,
    client: ApiClient,
    idem_key: str,
    body: PaymentCreate,
) -> CreateResult:
    req_hash = request_hash(body)

    cached = await redis.get(_cache_key(client.id, idem_key))
    if cached is not None:
        doc = json.loads(cached)
        return _replay(doc["hash"], req_hash, doc["status"], doc["body"])

    async with session_factory() as session, session.begin():
        inserted = (
            await session.execute(
                pg_insert(IdempotencyKey)
                .values(client_id=client.id, key=idem_key, request_hash=req_hash)
                .on_conflict_do_nothing(constraint="uq_idempotency_client_key")
                .returning(IdempotencyKey.id)
            )
        ).scalar_one_or_none()

        if inserted is None:
            existing = (
                await session.execute(
                    select(IdempotencyKey).where(
                        IdempotencyKey.client_id == client.id, IdempotencyKey.key == idem_key
                    )
                )
            ).scalar_one()
            if existing.response_body is None:  # unreachable in READ COMMITTED; defensive
                raise ApiError(409, "request_in_progress", "Original request still in progress")
            return _replay(
                existing.request_hash,
                req_hash,
                existing.response_status or 202,
                existing.response_body,
            )

        payment = await _create_payment_row(session, redis, client, body)
        response = PaymentOut.model_validate(payment).model_dump(mode="json")
        row = await session.get(IdempotencyKey, inserted)
        assert row is not None
        row.response_status = 202
        row.response_body = response

    PAYMENTS_CREATED.inc()
    await redis.set(
        _cache_key(client.id, idem_key),
        json.dumps({"hash": req_hash, "status": 202, "body": response}),
        ex=settings.idempotency_cache_ttl_seconds,
    )
    return CreateResult(202, response, replayed=False, payment_id=payment.id)


async def _create_payment_row(
    session: AsyncSession, redis: Redis, client: ApiClient, body: PaymentCreate
) -> Payment:
    if body.source_account_id == body.destination_account_id:
        raise ApiError(422, "same_account", "source and destination must differ")

    try:
        quote = await get_valid_quote(session, redis, body.quote_id, client.id)
    except QuoteInvalid as e:
        raise ApiError(422, "invalid_quote", str(e)) from e

    src = await session.get(Account, body.source_account_id)
    dst = await session.get(Account, body.destination_account_id)
    if src is None or src.client_id != client.id or src.kind != "WALLET":
        raise ApiError(404, "account_not_found", "source account not found")
    if dst is None or dst.kind != "WALLET":
        raise ApiError(404, "account_not_found", "destination account not found")
    if src.currency != quote.from_currency or dst.currency != quote.to_currency:
        raise ApiError(422, "currency_mismatch", "accounts do not match the quote's currency pair")

    target = convert_minor(body.amount_minor, quote.rate, src.currency, dst.currency)
    if target <= 0:
        raise ApiError(422, "amount_too_small", "amount converts to less than one minor unit")

    payment = Payment(
        id=uuid.uuid4(),
        client_id=client.id,
        source_account_id=src.id,
        destination_account_id=dst.id,
        quote_id=body.quote_id,
        source_currency=src.currency,
        target_currency=dst.currency,
        source_amount_minor=body.amount_minor,
        target_amount_minor=target,
        fx_rate=quote.rate,
        status="CREATED",
    )
    session.add(payment)
    session.add(
        PaymentTransition(payment_id=payment.id, from_status=None, to_status="CREATED", actor="api")
    )
    try:
        await session.flush()
    except IntegrityError as e:  # unique(quote_id): quote already backs another payment
        raise ApiError(
            409, "quote_already_used", "quote was already used by another payment"
        ) from e
    await session.refresh(payment)  # server defaults (created_at)
    return payment
