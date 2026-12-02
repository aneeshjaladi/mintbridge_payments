"""Webhook dispatcher: drains the webhook_events outbox.

Rows are claimed with FOR UPDATE SKIP LOCKED so several dispatcher processes can run side by
side without double-sending. Delivery is at-least-once: receivers dedupe on the
`X-Mintbridge-Event-Id` header (and verify the HMAC + timestamp)."""

import asyncio
import json
import logging
from datetime import UTC, datetime, timedelta

import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from mintbridge.config import Settings
from mintbridge.core import WEBHOOK_DELIVERIES, log, sign_webhook
from mintbridge.models import ApiClient, WebhookEvent
from mintbridge.worker.settlement import backoff_delay

logger = logging.getLogger("mintbridge.worker.webhooks")


def serialize(payload: dict[str, object]) -> bytes:
    return json.dumps(payload, separators=(",", ":"), sort_keys=True).encode()


async def _deliver_one(
    http: httpx.AsyncClient, ev: WebhookEvent, client: ApiClient | None, settings: Settings
) -> None:
    ev.attempts += 1
    if client is None or not client.webhook_url or not client.webhook_secret:
        ev.status, ev.last_error = "FAILED", "no_webhook_configured"
        return
    body = serialize(ev.payload)
    ts = int(datetime.now(UTC).timestamp())  # fresh timestamp on EVERY attempt
    headers = {
        "Content-Type": "application/json",
        "X-Mintbridge-Event-Id": str(ev.id),
        "X-Mintbridge-Signature": sign_webhook(client.webhook_secret, ts, body),
    }
    error: str | None = None
    try:
        resp = await http.post(
            client.webhook_url,
            content=body,
            headers=headers,
            timeout=settings.webhook_timeout_seconds,
        )
        if 200 <= resp.status_code < 300:
            ev.status, ev.delivered_at, ev.last_error = "DELIVERED", datetime.now(UTC), None
            WEBHOOK_DELIVERIES.labels("delivered").inc()
            return
        error = f"http_{resp.status_code}"
    except httpx.HTTPError as e:
        error = type(e).__name__

    ev.last_error = error
    if ev.attempts >= settings.webhook_max_attempts:
        ev.status = "FAILED"
        WEBHOOK_DELIVERIES.labels("gave_up").inc()
        log(logger, "webhook gave up", logging.WARNING, event_id=str(ev.id), error=error)
    else:
        delay = backoff_delay(ev.attempts, 2.0, 600.0)
        ev.next_attempt_at = datetime.now(UTC) + timedelta(seconds=delay)
        WEBHOOK_DELIVERIES.labels("retry").inc()


async def deliver_due(
    sf: async_sessionmaker[AsyncSession],
    http: httpx.AsyncClient,
    settings: Settings,
    batch: int = 25,
) -> int:
    async with sf() as s, s.begin():
        events = (
            (
                await s.execute(
                    select(WebhookEvent)
                    .where(
                        WebhookEvent.status == "PENDING",
                        WebhookEvent.next_attempt_at <= datetime.now(UTC),
                    )
                    .order_by(WebhookEvent.next_attempt_at)
                    .limit(batch)
                    .with_for_update(skip_locked=True)
                )
            )
            .scalars()
            .all()
        )
        ids = {e.client_id for e in events}
        clients = (
            {
                c.id: c
                for c in (await s.execute(select(ApiClient).where(ApiClient.id.in_(ids)))).scalars()
            }
            if ids
            else {}
        )
        await asyncio.gather(
            *(_deliver_one(http, ev, clients.get(ev.client_id), settings) for ev in events)
        )
        return len(events)
