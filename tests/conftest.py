"""Test fixtures. Tests run against REAL Postgres / Redis / RabbitMQ via Testcontainers
(or against URLs in TEST_DATABASE_URL / TEST_REDIS_URL / TEST_RABBITMQ_URL, e.g. CI services)."""

import os
import uuid
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
import pytest
import pytest_asyncio
from alembic.config import Config
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from alembic import command
from mintbridge.config import Settings
from mintbridge.core import generate_api_key
from mintbridge.main import create_app
from mintbridge.models import ApiClient

ROOT = Path(__file__).resolve().parents[1]


@dataclass
class Urls:
    db: str
    redis: str
    rabbit: str | None = None


@pytest.fixture(scope="session")
def infra() -> Iterator[Urls]:
    if os.getenv("TEST_DATABASE_URL") and os.getenv("TEST_REDIS_URL"):
        yield Urls(
            os.environ["TEST_DATABASE_URL"],
            os.environ["TEST_REDIS_URL"],
            os.getenv("TEST_RABBITMQ_URL"),
        )
        return
    from testcontainers.postgres import PostgresContainer
    from testcontainers.redis import RedisContainer

    with (
        PostgresContainer("postgres:16-alpine", driver="asyncpg") as pg,
        RedisContainer("redis:7-alpine") as r,
    ):
        yield Urls(
            pg.get_connection_url(),
            f"redis://{r.get_container_host_ip()}:{r.get_exposed_port(6379)}/0",
        )


@pytest.fixture(scope="session")
def rabbit_url(infra: Urls) -> Iterator[str]:
    if infra.rabbit:
        yield infra.rabbit
        return
    from testcontainers.rabbitmq import RabbitMqContainer

    with RabbitMqContainer("rabbitmq:3.13-alpine") as mq:
        yield f"amqp://guest:guest@{mq.get_container_host_ip()}:{mq.get_exposed_port(5672)}/"


@pytest.fixture(scope="session")
def settings(infra: Urls) -> Settings:
    cfg = Config(str(ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(ROOT / "alembic"))
    cfg.set_main_option("sqlalchemy.url", infra.db)
    command.upgrade(cfg, "head")  # real migrations, not create_all
    return Settings(
        database_url=infra.db,
        redis_url=infra.redis,
        db_pool_size=30,
        db_max_overflow=30,
        retry_base_delay_seconds=0.05,
        retry_max_delay_seconds=0.2,
        max_settlement_attempts=4,
        allow_insecure_webhooks=True,
    )


class FakePublisher:
    """In-memory stand-in so API tests don't need a broker (a real-broker test exists too)."""

    def __init__(self) -> None:
        self.settlements: list[uuid.UUID] = []
        self.fail = False

    async def publish_settlement(self, payment_id: uuid.UUID, attempt: int = 0) -> None:
        if self.fail:
            raise ConnectionError("broker down")
        self.settlements.append(payment_id)

    async def publish_retry(
        self, payment_id: uuid.UUID, attempt: int, delay_seconds: float
    ) -> None: ...
    async def publish_dead(self, payment_id: uuid.UUID, attempt: int, reason: str) -> None: ...
    async def close(self) -> None: ...


@dataclass
class Env:
    app: Any
    http: httpx.AsyncClient
    sf: async_sessionmaker[AsyncSession]
    publisher: FakePublisher
    settings: Settings
    redis: Any
    created: list[str] = field(default_factory=list)


@pytest_asyncio.fixture(scope="session")
async def env(settings: Settings) -> AsyncIterator[Env]:
    publisher = FakePublisher()
    app = create_app(settings, publisher=publisher)  # type: ignore[arg-type]
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test", timeout=60
        ) as http:
            yield Env(app, http, app.state.session_factory, publisher, settings, app.state.redis)


@dataclass
class Tenant:
    client_id: uuid.UUID
    key: str
    headers: dict[str, str]
    webhook_secret: str | None = None


async def make_tenant(
    env: Env,
    *,
    admin: bool = False,
    rate_limit: int = 100_000,
    webhook_url: str | None = None,
) -> Tenant:
    plaintext, prefix, key_hash = generate_api_key()
    secret = "whsec_test_" + uuid.uuid4().hex if webhook_url else None
    async with env.sf() as s, s.begin():
        c = ApiClient(
            name="t-" + uuid.uuid4().hex[:6],
            key_prefix=prefix,
            key_hash=key_hash,
            is_admin=admin,
            rate_limit_per_minute=rate_limit,
            webhook_url=webhook_url,
            webhook_secret=secret,
        )
        s.add(c)
    return Tenant(c.id, plaintext, {"X-API-Key": plaintext}, secret)


@dataclass
class World:
    tenant: Tenant
    src: str
    dst: str
    quote: str
    from_ccy: str
    to_ccy: str


async def make_world(
    env: Env,
    tenant: Tenant | None = None,
    funding: int = 1_000_000,
    from_ccy: str = "USD",
    to_ccy: str = "EUR",
) -> World:
    t = tenant or await make_tenant(env)
    h = env.http
    src = (
        await h.post("/accounts", json={"name": "payer", "currency": from_ccy}, headers=t.headers)
    ).json()["id"]
    dst = (
        await h.post("/accounts", json={"name": "payee", "currency": to_ccy}, headers=t.headers)
    ).json()["id"]
    if funding:
        r = await h.post(f"/accounts/{src}/fund", json={"amount_minor": funding}, headers=t.headers)
        assert r.status_code == 200, r.text
    quote = await new_quote(env, t, from_ccy, to_ccy)
    return World(t, src, dst, quote, from_ccy, to_ccy)


async def new_quote(env: Env, t: Tenant, from_ccy: str, to_ccy: str) -> str:
    r = await env.http.post(
        "/quotes", json={"from_currency": from_ccy, "to_currency": to_ccy}, headers=t.headers
    )
    assert r.status_code == 201, r.text
    return str(r.json()["id"])


def payment_body(w: World, amount: int = 10_000, quote: str | None = None) -> dict[str, Any]:
    return {
        "source_account_id": w.src,
        "destination_account_id": w.dst,
        "quote_id": quote or w.quote,
        "amount_minor": amount,
    }


async def post_payment(
    env: Env, w: World, amount: int = 10_000, key: str | None = None, quote: str | None = None
) -> httpx.Response:
    return await env.http.post(
        "/payments",
        json=payment_body(w, amount, quote),
        headers={**w.tenant.headers, "Idempotency-Key": key or uuid.uuid4().hex},
    )
