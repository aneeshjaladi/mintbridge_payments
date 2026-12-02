"""The ONLY place a payment's status is allowed to change.

    CREATED -> PENDING -> SETTLED -> REFUNDED
                      \\-> FAILED

Every transition (1) takes a row lock, (2) validates against ALLOWED, (3) writes an audit row and
(4) enqueues a webhook event - all inside the caller's DB transaction, so state, audit trail and
notification can never disagree.
"""

import uuid
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from mintbridge.core import TRANSITIONS
from mintbridge.models import ApiClient, Payment, PaymentTransition, WebhookEvent

ALLOWED: dict[str, frozenset[str]] = {
    "CREATED": frozenset({"PENDING"}),
    "PENDING": frozenset({"SETTLED", "FAILED"}),
    "SETTLED": frozenset({"REFUNDED"}),
    "FAILED": frozenset(),
    "REFUNDED": frozenset(),
}
TERMINAL = frozenset({"FAILED", "REFUNDED"})


class InvalidTransition(Exception):
    def __init__(self, from_status: str, to_status: str) -> None:
        super().__init__(f"illegal transition {from_status} -> {to_status}")
        self.from_status = from_status
        self.to_status = to_status


def can_transition(from_status: str, to_status: str) -> bool:
    return to_status in ALLOWED.get(from_status, frozenset())


def payment_payload(p: Payment) -> dict[str, object]:
    return {
        "payment_id": str(p.id),
        "status": p.status,
        "source_amount_minor": p.source_amount_minor,
        "source_currency": p.source_currency,
        "target_amount_minor": p.target_amount_minor,
        "target_currency": p.target_currency,
        "failure_reason": p.failure_reason,
        "bank_reference": p.bank_reference,
    }


async def transition(
    session: AsyncSession,
    payment_id: uuid.UUID,
    to_status: str,
    actor: str,
    reason: str | None = None,
) -> Payment:
    payment = (
        await session.execute(
            select(Payment)
            .where(Payment.id == payment_id)
            .with_for_update(key_share=True)  # FOR NO KEY UPDATE: does not block FK checks
            .execution_options(populate_existing=True)
        )
    ).scalar_one()

    if not can_transition(payment.status, to_status):
        raise InvalidTransition(payment.status, to_status)

    from_status = payment.status
    payment.status = to_status
    if to_status == "FAILED":
        payment.failure_reason = reason
    session.add(
        PaymentTransition(
            payment_id=payment.id,
            from_status=from_status,
            to_status=to_status,
            actor=actor,
            reason=reason,
        )
    )

    client = await session.get(ApiClient, payment.client_id)
    if client is not None and client.webhook_url:
        session.add(
            WebhookEvent(
                client_id=client.id,
                payment_id=payment.id,
                event_type=f"payment.{to_status.lower()}",
                payload={
                    "type": f"payment.{to_status.lower()}",
                    "created_at": datetime.now(UTC).isoformat(),
                    "data": payment_payload(payment),
                },
            )
        )
    await session.flush()
    TRANSITIONS.labels(to_status).inc()
    return payment
