"""Database schema.

Money is always an integer number of minor units (cents / paise). There are no floats
anywhere in the money path. Positivity and consistency are enforced with CHECK constraints,
not just application code.
"""

import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


def _uuid() -> uuid.UUID:
    return uuid.uuid4()


PAYMENT_STATES = ("CREATED", "PENDING", "SETTLED", "FAILED", "REFUNDED")


class ApiClient(Base):
    """A tenant. API keys are stored only as SHA-256 hashes."""

    __tablename__ = "api_clients"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=_uuid)
    name: Mapped[str] = mapped_column(String(100), nullable=False)
    key_prefix: Mapped[str] = mapped_column(String(16), nullable=False)  # for humans / logs
    key_hash: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    webhook_url: Mapped[str | None] = mapped_column(String(500))
    webhook_secret: Mapped[str | None] = mapped_column(String(100))
    rate_limit_per_minute: Mapped[int] = mapped_column(Integer, nullable=False, default=120)
    is_admin: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    __table_args__ = (
        CheckConstraint("rate_limit_per_minute > 0", name="ck_clients_rate_positive"),
    )


class Account(Base):
    __tablename__ = "accounts"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=_uuid)
    client_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("api_clients.id"))
    name: Mapped[str] = mapped_column(String(100), nullable=False)
    kind: Mapped[str] = mapped_column(String(20), nullable=False)  # WALLET | SYSTEM
    currency: Mapped[str] = mapped_column(String(3), nullable=False)
    # balance = sum(credits) - sum(debits). Invariant checked by /ledger/integrity.
    balance_minor: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    allow_negative: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    __table_args__ = (
        CheckConstraint("kind IN ('WALLET','SYSTEM')", name="ck_accounts_kind"),
        CheckConstraint("allow_negative OR balance_minor >= 0", name="ck_accounts_no_overdraft"),
        # one system account per (name, currency), e.g. FX_POSITION/USD
        Index(
            "uq_system_account",
            "name",
            "currency",
            unique=True,
            postgresql_where="kind = 'SYSTEM'",
        ),
    )


class FxQuote(Base):
    __tablename__ = "fx_quotes"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=_uuid)
    client_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("api_clients.id"), nullable=False)
    from_currency: Mapped[str] = mapped_column(String(3), nullable=False)
    to_currency: Mapped[str] = mapped_column(String(3), nullable=False)
    rate: Mapped[Decimal] = mapped_column(Numeric(20, 10), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (CheckConstraint("rate > 0", name="ck_quotes_rate_positive"),)


class Payment(Base):
    __tablename__ = "payments"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=_uuid)
    client_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("api_clients.id"), nullable=False)
    source_account_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("accounts.id"), nullable=False)
    destination_account_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("accounts.id"), nullable=False
    )
    # a quote can back exactly one payment; the UNIQUE makes double-use impossible
    quote_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("fx_quotes.id"), nullable=False, unique=True
    )
    source_currency: Mapped[str] = mapped_column(String(3), nullable=False)
    target_currency: Mapped[str] = mapped_column(String(3), nullable=False)
    source_amount_minor: Mapped[int] = mapped_column(BigInteger, nullable=False)
    target_amount_minor: Mapped[int] = mapped_column(BigInteger, nullable=False)
    fx_rate: Mapped[Decimal] = mapped_column(Numeric(20, 10), nullable=False)
    status: Mapped[str] = mapped_column(String(10), nullable=False, default="CREATED")
    failure_reason: Mapped[str | None] = mapped_column(String(200))
    bank_reference: Mapped[str | None] = mapped_column(String(100))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    __table_args__ = (
        CheckConstraint("source_amount_minor > 0", name="ck_payments_source_positive"),
        CheckConstraint("target_amount_minor > 0", name="ck_payments_target_positive"),
        CheckConstraint("fx_rate > 0", name="ck_payments_rate_positive"),
        CheckConstraint(
            "status IN ('CREATED','PENDING','SETTLED','FAILED','REFUNDED')",
            name="ck_payments_status",
        ),
        Index("ix_payments_status_created", "status", "created_at"),
        Index("ix_payments_client_created", "client_id", "created_at"),
    )


class PaymentTransition(Base):
    """Append-only audit trail of every state change."""

    __tablename__ = "payment_transitions"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    payment_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("payments.id"), nullable=False)
    from_status: Mapped[str | None] = mapped_column(String(10))
    to_status: Mapped[str] = mapped_column(String(10), nullable=False)
    actor: Mapped[str] = mapped_column(String(50), nullable=False)
    reason: Mapped[str | None] = mapped_column(String(200))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    __table_args__ = (Index("ix_transitions_payment", "payment_id", "id"),)


class LedgerEntry(Base):
    """One leg of a double-entry transaction. amount_minor is always positive;
    direction says whether it's a debit or a credit. Per currency, sum(debits)==sum(credits)."""

    __tablename__ = "ledger_entries"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    txn_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False, index=True)
    payment_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("payments.id"))
    kind: Mapped[str] = mapped_column(String(12), nullable=False)  # FUNDING|SETTLEMENT|REFUND
    leg: Mapped[int] = mapped_column(Integer, nullable=False)
    account_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("accounts.id"), nullable=False)
    direction: Mapped[str] = mapped_column(String(6), nullable=False)
    amount_minor: Mapped[int] = mapped_column(BigInteger, nullable=False)
    currency: Mapped[str] = mapped_column(String(3), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    __table_args__ = (
        CheckConstraint("amount_minor > 0", name="ck_ledger_amount_positive"),
        CheckConstraint("direction IN ('DEBIT','CREDIT')", name="ck_ledger_direction"),
        CheckConstraint("kind IN ('FUNDING','SETTLEMENT','REFUND')", name="ck_ledger_kind"),
        # belt and braces: even a buggy/duplicated worker cannot post the same leg twice
        UniqueConstraint("payment_id", "kind", "leg", name="uq_ledger_payment_kind_leg"),
        Index("ix_ledger_account", "account_id"),
    )


class IdempotencyKey(Base):
    __tablename__ = "idempotency_keys"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    client_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("api_clients.id"), nullable=False)
    key: Mapped[str] = mapped_column(String(255), nullable=False)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    response_status: Mapped[int | None] = mapped_column(Integer)
    response_body: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    __table_args__ = (UniqueConstraint("client_id", "key", name="uq_idempotency_client_key"),)


class WebhookEvent(Base):
    """Transactional outbox for webhooks: written in the same DB transaction as the state
    change, delivered later by the dispatcher."""

    __tablename__ = "webhook_events"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=_uuid)
    client_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("api_clients.id"), nullable=False)
    payment_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("payments.id"), nullable=False)
    event_type: Mapped[str] = mapped_column(String(50), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    status: Mapped[str] = mapped_column(String(10), nullable=False, default="PENDING")
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    next_attempt_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    last_error: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    delivered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    __table_args__ = (
        CheckConstraint("status IN ('PENDING','DELIVERED','FAILED')", name="ck_webhook_status"),
        Index("ix_webhook_due", "status", "next_attempt_at"),
    )
