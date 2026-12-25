"""
Orchestrator entrypoint — the FastAPI application factory.

APPLICATION LIFECYCLE (FastAPI Lifespan)
───────────────────────────────────────
FastAPI 0.93+ uses `lifespan` context managers instead of `on_startup`/`on_shutdown`.
This is better because:
1. Resources are guaranteed to be cleaned up (finally block)
2. Dependencies between startup steps are explicit
3. The `yield` pattern makes the lifecycle visible

The lifespan flow:
  startup:
    1. Connect to PostgreSQL → create tables
    2. Connect to Redis → create consumer groups
    3. Set app.state with shared resources
  ← app serves requests ←
  shutdown:
    4. Close Redis connection
    5. Dispose DB engine (close connection pool)

WHY NOT ALEMBIC FOR TABLE CREATION?
───────────────────────────────────
In production, you'd use Alembic migrations. But for development,
`create_all()` is faster to iterate. We'll add Alembic in Phase 5
when we have a stable schema.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from pathlib import Path

import redis.asyncio as aioredis
import structlog
import uvicorn
from fastapi import FastAPI, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from src.orchestrator.api.middleware import MetricsMiddleware, RequestLoggingMiddleware
from src.orchestrator.api.rate_limiter import RateLimitMiddleware
from src.orchestrator.api.routes import router
from src.orchestrator.config import settings
from src.orchestrator.metrics import APP_INFO, QUEUE_DEPTH
from src.orchestrator.models.database import Base, create_db_engine, create_session_factory
from src.orchestrator.services.aggregator import ResultsAggregator
from src.orchestrator.services.broker import TaskBroker
from src.orchestrator.services.store import TestStore

logger = structlog.get_logger()


# ─── Structured Logging Configuration ────────────────────────────────────────

structlog.configure(
    processors=[
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        structlog.processors.StackInfoRenderer(),
        structlog.dev.set_exc_info,
        structlog.processors.TimeStamper(fmt="iso"),
        # In production, use JSONRenderer for machine parsing.
        # In dev, use ConsoleRenderer for human readability.
        structlog.dev.ConsoleRenderer() if settings.debug else structlog.processors.JSONRenderer(),
    ],
    wrapper_class=structlog.make_filtering_bound_logger(0),  # 0 = DEBUG level (show all)
    context_class=dict,
    logger_factory=structlog.PrintLoggerFactory(),
    cache_logger_on_first_use=True,
)


# ─── Application Lifespan ────────────────────────────────────────────────────


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Manage application lifecycle — startup and shutdown.

    Everything before `yield` runs at startup.
    Everything after `yield` runs at shutdown.
    If startup fails, the app won't start serving traffic.
    """
    logger.info("starting_orchestrator", version=settings.app_version)

    # ── Startup ───────────────────────────────────────────────────────────

    # 1. Database
    engine = create_db_engine(settings.database_url)
    session_factory = create_session_factory(engine)

    # Create tables (dev only — use Alembic migrations in production)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    logger.info("database_connected", url=settings.database_url.split("@")[-1])  # Log host only, not credentials

    # 2. Redis
    redis_client = aioredis.from_url(
        settings.redis_url,
        decode_responses=True,  # Return strings instead of bytes
    )
    await redis_client.ping()
    logger.info("redis_connected", url=settings.redis_url)

    # 3. Initialize services
    store = TestStore(session_factory)
    broker = TaskBroker(redis_client)
    await broker.ensure_consumer_group()

    aggregator = ResultsAggregator(redis_client, store)
    await aggregator.ensure_consumer_group()

    # 4. Store in app.state for dependency injection
    app.state.engine = engine
    app.state.session_factory = session_factory
    app.state.redis = redis_client
    app.state.store = store
    app.state.broker = broker
    app.state.aggregator = aggregator

    # Set application info metric
    APP_INFO.info({
        "version": settings.app_version,
        "app_name": settings.app_name,
    })

    # Background task to update queue depth metric periodically
    async def update_queue_depth_loop():
        try:
            while True:
                try:
                    depth = await broker.get_queue_depth()
                    QUEUE_DEPTH.set(depth)
                except Exception as e:
                    logger.error("queue_depth_update_failed", error=str(e))
                await asyncio.sleep(5)
        except asyncio.CancelledError:
            logger.debug("queue_depth_loop_cancelled")

    bg_task = asyncio.create_task(update_queue_depth_loop())
    aggregator_task = asyncio.create_task(aggregator.run())

    logger.info("orchestrator_ready", port=settings.port)

    yield  # ← App serves requests here

    # ── Shutdown ──────────────────────────────────────────────────────────
    logger.info("shutting_down_orchestrator")

    aggregator.stop()
    aggregator_task.cancel()
    try:
        await aggregator_task
    except asyncio.CancelledError:
        pass

    bg_task.cancel()
    try:
        await bg_task
    except asyncio.CancelledError:
        pass

    await redis_client.close()
    await engine.dispose()

    logger.info("orchestrator_stopped")


# ─── Application Factory ─────────────────────────────────────────────────────


def create_app() -> FastAPI:
    """Create and configure the FastAPI application.

    WHY A FACTORY FUNCTION?
    ───────────────────────
    1. Tests can call create_app() with different settings
    2. Multiple app instances possible (e.g., for testing)
    3. Avoids module-level side effects
    """
    app = FastAPI(
        title=settings.app_name,
        description=(
            "A distributed load testing platform with containerized workers, "
            "autoscaling, and real-time metrics. Built for learning distributed "
            "systems and DevSecOps practices."
        ),
        version=settings.app_version,
        lifespan=lifespan,
        docs_url="/docs",       # Swagger UI
        redoc_url="/redoc",     # ReDoc
        openapi_url="/openapi.json",
    )

    # ── CORS ──────────────────────────────────────────────────────────────
    # SECURITY: In production, restrict origins to your dashboard domain.
    # Allow-all is only acceptable for local development.
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"] if settings.debug else [],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    # ── Custom Middleware (order matters — last added = outermost) ─────
    # Execution order: Logging → RateLimit → Metrics → Handler
    app.add_middleware(MetricsMiddleware)
    app.add_middleware(RateLimitMiddleware)
    app.add_middleware(RequestLoggingMiddleware)

    # ── Routes ────────────────────────────────────────────────────────────
    app.include_router(router)

    # ── Prometheus Metrics Endpoint ───────────────────────────────────────
    # Direct route avoids Starlette Mount("/") shadowing /metrics without trailing slash.
    @app.get("/metrics", include_in_schema=False)
    async def metrics_endpoint() -> Response:
        return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    # ── Web Dashboard (Phase 6) ───────────────────────────────────────────
    # Mounted last so API, OpenAPI docs, health probes, and /metrics take priority.
    dashboard_dir = Path(__file__).resolve().parents[2] / "dashboard"
    if dashboard_dir.is_dir():
        app.mount(
            "/",
            StaticFiles(directory=str(dashboard_dir), html=True),
            name="dashboard",
        )

    return app


# ─── Entry Point ──────────────────────────────────────────────────────────────

app = create_app()

if __name__ == "__main__":
    uvicorn.run(
        "src.orchestrator.main:app",
        host=settings.host,
        port=settings.port,
        reload=settings.debug,
        log_level="debug" if settings.debug else "info",
    )
