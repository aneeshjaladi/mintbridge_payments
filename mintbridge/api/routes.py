import logging
import uuid
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Header, Response
from sqlalchemy import select

from mintbridge.api.deps import (
    CurrentClient,
    PublisherDep,
    RedisDep,
    SessionFactoryDep,
    SettingsDep,
    require_admin,
)
from mintbridge.errors import ApiError
from mintbridge.models import Account, Payment, PaymentTransition
from mintbridge.schemas import (
    AccountCreate,
    AccountOut,
    FundRequest,
    PaymentCreate,
    PaymentOut,
    QuoteCreate,
    QuoteOut,
)
from mintbridge.services import fx, ledger, payments
from mintbridge.services.state_machine import InvalidTransition, transition

# Handlers open their own explicit transaction (`async with sf() as s, s.begin()`) so the commit
# happens BEFORE the response is returned - no read-your-writes race with the client.

router = APIRouter()
logger = logging.getLogger("mintbridge.api")


# ------------------------------------------------------------------ accounts


@router.post("/accounts", response_model=AccountOut, status_code=201)
async def create_account(
    body: AccountCreate, client: CurrentClient, sf: SessionFactoryDep
) -> Account:
    async with sf() as s, s.begin():
        acc = Account(client_id=client.id, name=body.name, kind="WALLET", currency=body.currency)
        s.add(acc)
    return acc


@router.post("/accounts/{account_id}/fund", response_model=AccountOut)
async def fund_account(
    account_id: uuid.UUID, body: FundRequest, client: CurrentClient, sf: SessionFactoryDep
) -> Account:
    """Sandbox top-up (posts a balanced FUNDING ledger transaction)."""
    async with sf() as s, s.begin():
        acc = await s.get(Account, account_id)
        if acc is None or acc.client_id != client.id:
            raise ApiError(404, "account_not_found", "account not found")
        await ledger.fund_account(s, acc, body.amount_minor)
    return acc


@router.get("/accounts/{account_id}", response_model=AccountOut)
async def get_account(
    account_id: uuid.UUID, client: CurrentClient, sf: SessionFactoryDep
) -> Account:
    async with sf() as s:
        acc = await s.get(Account, account_id)
    if acc is None or acc.client_id != client.id:
        raise ApiError(404, "account_not_found", "account not found")
    return acc


# ------------------------------------------------------------------ quotes


@router.post("/quotes", response_model=QuoteOut, status_code=201)
async def create_quote(
    body: QuoteCreate,
    client: CurrentClient,
    sf: SessionFactoryDep,
    redis: RedisDep,
    settings: SettingsDep,
) -> Any:
    async with sf() as s, s.begin():
        # commit before the Redis key is usable by a payment request (see fx.create_quote)
        quote = await fx.create_quote(
            s, redis, settings, client.id, body.from_currency, body.to_currency
        )
    return quote


# ------------------------------------------------------------------ payments


@router.post("/payments", response_model=PaymentOut, status_code=202)
async def create_payment(
    body: PaymentCreate,
    response: Response,
    client: CurrentClient,
    idempotency_key: Annotated[str, Header(min_length=1, max_length=255)],
    redis: RedisDep,
    settings: SettingsDep,
    sf: SessionFactoryDep,
    publisher: PublisherDep,
) -> dict[str, Any]:
    result = await payments.create_payment(sf, redis, settings, client, idempotency_key, body)
    response.status_code = result.status_code
    if result.replayed:
        response.headers["Idempotent-Replayed"] = "true"
    if result.payment_id is not None:
        # Published AFTER commit. If this fails the payment stays CREATED and the worker's
        # sweeper re-publishes it, so we still answer 202: the payment is durably accepted.
        try:
            await publisher.publish_settlement(result.payment_id)
        except Exception:
            logger.exception("publish failed; sweeper will retry")
    return result.body


async def _own_payment(s: Any, payment_id: uuid.UUID, client_id: uuid.UUID) -> Payment:
    p = await s.get(Payment, payment_id)
    if p is None or p.client_id != client_id:
        raise ApiError(404, "payment_not_found", "payment not found")
    return p


@router.get("/payments/{payment_id}", response_model=PaymentOut)
async def get_payment(
    payment_id: uuid.UUID, client: CurrentClient, sf: SessionFactoryDep
) -> Payment:
    async with sf() as s:
        return await _own_payment(s, payment_id, client.id)


@router.get("/payments/{payment_id}/transitions")
async def payment_transitions(
    payment_id: uuid.UUID, client: CurrentClient, sf: SessionFactoryDep
) -> list[dict[str, object]]:
    async with sf() as s:
        await _own_payment(s, payment_id, client.id)
        rows = (
            await s.execute(
                select(PaymentTransition)
                .where(PaymentTransition.payment_id == payment_id)
                .order_by(PaymentTransition.id)
            )
        ).scalars()
        return [
            {
                "from": t.from_status,
                "to": t.to_status,
                "actor": t.actor,
                "reason": t.reason,
                "at": t.created_at.isoformat(),
            }
            for t in rows
        ]


@router.post("/payments/{payment_id}/refund", response_model=PaymentOut)
async def refund_payment(
    payment_id: uuid.UUID, client: CurrentClient, sf: SessionFactoryDep
) -> Payment:
    async with sf() as s, s.begin():
        await _own_payment(s, payment_id, client.id)
        try:
            p = await transition(s, payment_id, "REFUNDED", "api")
            await ledger.post_refund(s, p)  # rolls the transition back too if it fails
        except InvalidTransition as e:
            raise ApiError(409, "invalid_state", str(e)) from e
        except ledger.InsufficientFunds as e:
            raise ApiError(409, "insufficient_funds", "recipient no longer holds the funds") from e
    return p


# ------------------------------------------------------------------ ledger (admin)


@router.get("/ledger/integrity", dependencies=[Depends(require_admin)])
async def ledger_integrity(sf: SessionFactoryDep) -> dict[str, object]:
    async with sf() as s:
        return await ledger.integrity_report(s)
