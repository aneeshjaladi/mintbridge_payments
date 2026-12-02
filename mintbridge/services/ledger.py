"""Double-entry ledger.

Convention: every account's balance = sum(credits) - sum(debits). A wallet is a liability of the
platform (credit-normal), so crediting a wallet increases what the customer can spend.

A cross-currency payment of S source -> T target posts four legs, balanced PER CURRENCY:
    DEBIT  payer wallet        S src      CREDIT FX_POSITION/src  S src
    DEBIT  FX_POSITION/tgt     T tgt      CREDIT payee wallet     T tgt
Money never changes currency inside a leg, so "sum of all entries is zero" holds per currency.

Concurrency: every posting locks all touched accounts with SELECT ... FOR UPDATE in a fixed
(id-sorted) order, which both serialises balance updates and rules out lock-order deadlocks.
"""

import uuid
from dataclasses import dataclass

from sqlalchemy import case, func, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from mintbridge.models import Account, LedgerEntry, Payment


class InsufficientFunds(Exception):
    pass


@dataclass(frozen=True)
class Leg:
    account_id: uuid.UUID
    direction: str  # DEBIT | CREDIT
    amount_minor: int
    currency: str


async def get_system_account(session: AsyncSession, name: str, currency: str) -> Account:
    await session.execute(
        pg_insert(Account)
        .values(
            id=uuid.uuid4(),
            name=name,
            kind="SYSTEM",
            currency=currency,
            balance_minor=0,
            allow_negative=True,
        )
        .on_conflict_do_nothing(
            index_elements=["name", "currency"],
            index_where=text("kind = 'SYSTEM'"),  # must match the partial index predicate verbatim
        )
    )
    return (
        await session.execute(
            select(Account).where(
                Account.kind == "SYSTEM", Account.name == name, Account.currency == currency
            )
        )
    ).scalar_one()


async def _lock_accounts(session: AsyncSession, ids: set[uuid.UUID]) -> dict[uuid.UUID, Account]:
    rows = (
        await session.execute(
            select(Account)
            .where(Account.id.in_(ids))
            .order_by(Account.id)
            .with_for_update(key_share=True)  # FOR NO KEY UPDATE: does not block FK checks
            .execution_options(populate_existing=True)
        )
    ).scalars()
    return {a.id: a for a in rows}


async def _post(
    session: AsyncSession,
    legs: list[Leg],
    kind: str,
    payment_id: uuid.UUID | None,
) -> None:
    # Invariant: balanced per currency. Refuse to write anything unbalanced.
    net: dict[str, int] = {}
    for leg in legs:
        net[leg.currency] = net.get(leg.currency, 0) + (
            leg.amount_minor if leg.direction == "DEBIT" else -leg.amount_minor
        )
    if any(v != 0 for v in net.values()):
        raise AssertionError(f"unbalanced ledger transaction: {net}")

    accounts = await _lock_accounts(session, {leg.account_id for leg in legs})

    # Compute resulting balances first so we fail BEFORE writing any entry.
    delta: dict[uuid.UUID, int] = {}
    for leg in legs:
        delta[leg.account_id] = delta.get(leg.account_id, 0) + (
            leg.amount_minor if leg.direction == "CREDIT" else -leg.amount_minor
        )
    for acc_id, d in delta.items():
        acc = accounts[acc_id]
        if not acc.allow_negative and acc.balance_minor + d < 0:
            raise InsufficientFunds(f"account {acc_id} balance {acc.balance_minor} < {-d}")

    txn_id = uuid.uuid4()
    for i, leg in enumerate(legs, start=1):
        session.add(
            LedgerEntry(
                txn_id=txn_id,
                payment_id=payment_id,
                kind=kind,
                leg=i,
                account_id=leg.account_id,
                direction=leg.direction,
                amount_minor=leg.amount_minor,
                currency=leg.currency,
            )
        )
    for acc_id, d in delta.items():
        accounts[acc_id].balance_minor += d
    await session.flush()


async def _payment_legs(session: AsyncSession, p: Payment, reverse: bool) -> list[Leg]:
    def d(direction: str) -> str:
        if not reverse:
            return direction
        return "CREDIT" if direction == "DEBIT" else "DEBIT"

    if p.source_currency == p.target_currency:
        return [
            Leg(p.source_account_id, d("DEBIT"), p.source_amount_minor, p.source_currency),
            Leg(p.destination_account_id, d("CREDIT"), p.target_amount_minor, p.target_currency),
        ]
    fx_src = await get_system_account(session, "FX_POSITION", p.source_currency)
    fx_tgt = await get_system_account(session, "FX_POSITION", p.target_currency)
    return [
        Leg(p.source_account_id, d("DEBIT"), p.source_amount_minor, p.source_currency),
        Leg(fx_src.id, d("CREDIT"), p.source_amount_minor, p.source_currency),
        Leg(fx_tgt.id, d("DEBIT"), p.target_amount_minor, p.target_currency),
        Leg(p.destination_account_id, d("CREDIT"), p.target_amount_minor, p.target_currency),
    ]


async def post_settlement(session: AsyncSession, payment: Payment) -> None:
    await _post(session, await _payment_legs(session, payment, False), "SETTLEMENT", payment.id)


async def post_refund(session: AsyncSession, payment: Payment) -> None:
    await _post(session, await _payment_legs(session, payment, True), "REFUND", payment.id)


async def fund_account(session: AsyncSession, account: Account, amount_minor: int) -> None:
    """Demo/sandbox top-up: DEBIT FUNDING/<ccy> (platform cash), CREDIT wallet."""
    funding = await get_system_account(session, "FUNDING", account.currency)
    await _post(
        session,
        [
            Leg(funding.id, "DEBIT", amount_minor, account.currency),
            Leg(account.id, "CREDIT", amount_minor, account.currency),
        ],
        "FUNDING",
        None,
    )


async def integrity_report(session: AsyncSession) -> dict[str, object]:
    """Whole-ledger checks:
    1. per currency, sum(debits) - sum(credits) == 0  (the 'sums to zero' invariant)
    2. every account's stored balance equals credits - debits recomputed from entries."""
    signed = case(
        (LedgerEntry.direction == "DEBIT", LedgerEntry.amount_minor),
        else_=-LedgerEntry.amount_minor,
    )
    rows = (
        await session.execute(
            select(LedgerEntry.currency, func.coalesce(func.sum(signed), 0), func.count())
            .group_by(LedgerEntry.currency)
            .order_by(LedgerEntry.currency)
        )
    ).all()
    per_currency = {c: {"net_minor": int(net), "entries": n} for c, net, n in rows}

    derived = (
        select(
            LedgerEntry.account_id.label("account_id"),
            func.sum(-signed).label("derived"),
        )
        .group_by(LedgerEntry.account_id)
        .subquery()
    )
    drift = (
        await session.execute(
            select(Account.id, Account.balance_minor, func.coalesce(derived.c.derived, 0))
            .outerjoin(derived, derived.c.account_id == Account.id)
            .where(Account.balance_minor != func.coalesce(derived.c.derived, 0))
        )
    ).all()
    return {
        "balanced": all(v["net_minor"] == 0 for v in per_currency.values()),
        "per_currency": per_currency,
        "accounts_with_balance_drift": [
            {"account_id": str(a), "stored": int(s), "derived": int(d)} for a, s, d in drift
        ],
    }
