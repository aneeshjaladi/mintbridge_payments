import time
from typing import Annotated

from fastapi import Depends, Header, Request, Response
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from mintbridge.config import Settings
from mintbridge.core import RATE_LIMITED, hash_api_key
from mintbridge.errors import ApiError
from mintbridge.models import ApiClient
from mintbridge.queue import SettlementPublisher


def get_settings_dep(request: Request) -> Settings:
    return request.app.state.settings


def get_redis(request: Request) -> Redis:
    return request.app.state.redis


def get_session_factory(request: Request) -> async_sessionmaker[AsyncSession]:
    return request.app.state.session_factory


def get_publisher(request: Request) -> SettlementPublisher:
    return request.app.state.publisher


async def rate_limit(redis: Redis, client: ApiClient, response: Response | None) -> None:
    """Fixed-window counter per API key in Redis (INCR + EXPIRE, one round trip)."""
    window = int(time.time() // 60)
    key = f"rl:{client.id}:{window}"
    pipe = redis.pipeline()
    pipe.incr(key)
    pipe.expire(key, 61)
    count = int((await pipe.execute())[0])
    limit = client.rate_limit_per_minute
    remaining = max(0, limit - count)
    if response is not None:
        response.headers["X-RateLimit-Limit"] = str(limit)
        response.headers["X-RateLimit-Remaining"] = str(remaining)
    if count > limit:
        RATE_LIMITED.inc()
        retry_after = 60 - int(time.time() % 60)
        raise ApiError(
            429,
            "rate_limited",
            "Too many requests",
            headers={
                "Retry-After": str(retry_after),
                "X-RateLimit-Limit": str(limit),
                "X-RateLimit-Remaining": "0",
            },
        )


async def authenticate(
    request: Request,
    response: Response,
    x_api_key: Annotated[str | None, Header()] = None,
) -> ApiClient:
    if not x_api_key:
        raise ApiError(401, "missing_api_key", "X-API-Key header required")
    sf = get_session_factory(request)
    async with sf() as session:
        client = (
            await session.execute(
                select(ApiClient).where(ApiClient.key_hash == hash_api_key(x_api_key))
            )
        ).scalar_one_or_none()
    if client is None:
        raise ApiError(401, "invalid_api_key", "Invalid API key")
    await rate_limit(get_redis(request), client, response)
    request.state.client_id = str(client.id)
    return client


async def require_admin(client: Annotated[ApiClient, Depends(authenticate)]) -> ApiClient:
    if not client.is_admin:
        raise ApiError(403, "forbidden", "admin key required")
    return client


CurrentClient = Annotated[ApiClient, Depends(authenticate)]
RedisDep = Annotated[Redis, Depends(get_redis)]
SettingsDep = Annotated[Settings, Depends(get_settings_dep)]
SessionFactoryDep = Annotated[async_sessionmaker[AsyncSession], Depends(get_session_factory)]
PublisherDep = Annotated[SettlementPublisher, Depends(get_publisher)]
