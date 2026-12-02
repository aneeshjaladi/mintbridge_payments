import logging
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.asyncio import Redis
from sqlalchemy import text

from mintbridge.api.routes import router
from mintbridge.config import Settings, get_settings
from mintbridge.core import (
    HTTP_LATENCY,
    HTTP_REQUESTS,
    configure_logging,
    log,
    make_engine,
    make_session_factory,
)
from mintbridge.errors import ApiError
from mintbridge.queue import RabbitPublisher, SettlementPublisher

logger = logging.getLogger("mintbridge.api")


def create_app(
    settings: Settings | None = None, publisher: SettlementPublisher | None = None
) -> FastAPI:
    settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        configure_logging(settings.log_level)
        engine = make_engine(settings)
        app.state.settings = settings
        app.state.engine = engine
        app.state.session_factory = make_session_factory(engine)
        app.state.redis = Redis.from_url(settings.redis_url)
        owns_publisher = publisher is None
        app.state.publisher = publisher or await RabbitPublisher.connect(settings.rabbitmq_url)
        try:
            yield
        finally:
            if owns_publisher:
                await app.state.publisher.close()
            await app.state.redis.aclose()
            await engine.dispose()

    app = FastAPI(title="Mintbridge", version="0.1.0", lifespan=lifespan)
    app.include_router(router)

    @app.exception_handler(ApiError)
    async def api_error_handler(_: Request, exc: ApiError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status,
            content={"error": {"code": exc.code, "message": exc.message}},
            headers=exc.headers,
        )

    @app.middleware("http")
    async def observe(request: Request, call_next):  # type: ignore[no-untyped-def]
        request_id = request.headers.get("x-request-id") or uuid.uuid4().hex
        start = time.perf_counter()
        status = 500
        try:
            response = await call_next(request)
            status = response.status_code
            response.headers["X-Request-ID"] = request_id
            return response
        finally:
            elapsed = time.perf_counter() - start
            route = request.scope.get("route")
            path = getattr(route, "path", "unmatched")
            HTTP_REQUESTS.labels(request.method, path, str(status)).inc()
            HTTP_LATENCY.labels(request.method, path).observe(elapsed)
            if path != "/metrics":
                # never log headers or bodies: they carry API keys and payment data
                log(
                    logger,
                    "request",
                    request_id=request_id,
                    method=request.method,
                    path=path,
                    status=status,
                    ms=round(elapsed * 1000, 1),
                    client_id=getattr(request.state, "client_id", None),
                )

    @app.get("/health")
    async def health() -> dict[str, str]:
        async with app.state.session_factory() as s:
            await s.execute(text("SELECT 1"))
        await app.state.redis.ping()
        return {"status": "ok"}

    @app.get("/metrics", include_in_schema=False)
    async def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app
