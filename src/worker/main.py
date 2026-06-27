"""
Worker entrypoint -- starts the consumer loop and metrics server.

SIGNAL HANDLING IN CONTAINERS (critical for K8s)
────────────────────────────────────────────────
When Kubernetes wants to stop a pod:
1. Pod is removed from Service endpoints (no new traffic from Service)
2. SIGTERM is sent to PID 1 in the container
3. K8s waits terminationGracePeriodSeconds (default: 30s)
4. If still running, SIGKILL is sent (force kill, ungraceful)

Our handler:
- Catches SIGTERM
- Signals the consumer to stop reading new messages
- Waits for the current batch to drain
- Exits cleanly

WHY NOT SIGINT?
───────────────
- SIGINT (Ctrl+C) is for interactive terminals
- SIGTERM is the standard "please shut down" signal
- K8s always sends SIGTERM first
- We handle both for local development convenience

THE METRICS SERVER
──────────────────
Workers need a /metrics HTTP endpoint for Prometheus to scrape.
We run a minimal FastAPI app on a separate port (9100) just for metrics.
This is a common pattern -- the "main work" (consuming/executing) doesn't
need an HTTP server, but observability does.

Alternative: Use prometheus_client's built-in start_http_server().
We use FastAPI instead because:
1. We can add /healthz and /readyz endpoints too
2. Consistent tech stack with the orchestrator
3. More control over the server lifecycle
"""

from __future__ import annotations

import asyncio
import signal
import sys

import redis.asyncio as aioredis
import structlog
import uvicorn
from fastapi import FastAPI
from prometheus_client import make_asgi_app

from src.worker.config import settings
from src.worker.consumer import TaskConsumer
from src.worker.metrics import WORKER_INFO

# ── Logging ───────────────────────────────────────────────────────────────────

structlog.configure(
    processors=[
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        structlog.processors.StackInfoRenderer(),
        structlog.dev.set_exc_info,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.JSONRenderer(),  # Always JSON in containers
    ],
    wrapper_class=structlog.make_filtering_bound_logger(0),
    context_class=dict,
    logger_factory=structlog.PrintLoggerFactory(),
    cache_logger_on_first_use=True,
)

logger = structlog.get_logger()


# ── Metrics + Health Server ───────────────────────────────────────────────────


def create_metrics_app() -> FastAPI:
    """Create a minimal FastAPI app for metrics and health endpoints.

    This runs alongside the consumer loop on a separate port.
    Prometheus scrapes /metrics, K8s probes hit /healthz and /readyz.
    """
    app = FastAPI(
        title="LoadForge Worker",
        docs_url=None,   # No Swagger UI needed for workers
        redoc_url=None,
    )

    # Mount Prometheus metrics
    metrics_app = make_asgi_app()
    app.mount("/metrics", metrics_app)

    @app.get("/healthz")
    async def healthz():
        """Liveness probe -- is the worker process alive?"""
        return {"status": "ok", "consumer": settings.consumer_name}

    @app.get("/readyz")
    async def readyz():
        """Readiness probe -- is the worker ready to process tasks?

        A worker is ready when it has an active Redis connection.
        We don't check "is it currently processing" because a ready
        worker might just be idle waiting for tasks.
        """
        # The consumer will set this to True once connected
        return {
            "status": "ok" if app.state.consumer_ready else "not_ready",
            "consumer": settings.consumer_name,
        }

    app.state.consumer_ready = False

    return app


# ── Main ──────────────────────────────────────────────────────────────────────


async def main() -> None:
    """Start the worker: connect to Redis, run consumer loop, serve metrics.

    CONCURRENCY MODEL:
    ──────────────────
    We run two things concurrently on the same event loop:
    1. The consumer loop (reads from Redis, executes HTTP requests)
    2. The metrics server (serves /metrics for Prometheus)

    Both are I/O-bound, so they share the event loop perfectly.
    The consumer loop blocks on XREADGROUP, which yields to the
    event loop so the metrics server can handle scrape requests.
    """
    logger.info(
        "worker_starting",
        consumer=settings.consumer_name,
        redis=settings.redis_url,
        stream=settings.task_stream,
        group=settings.consumer_group,
    )

    # Set worker info metric
    WORKER_INFO.info({
        "consumer_name": settings.consumer_name,
        "stream": settings.task_stream,
        "group": settings.consumer_group,
    })

    # ── Connect to Redis ──────────────────────────────────────────────────
    redis_client = aioredis.from_url(
        settings.redis_url,
        decode_responses=True,
    )

    try:
        await redis_client.ping()
        logger.info("redis_connected")
    except Exception as e:
        logger.error("redis_connection_failed", error=str(e))
        sys.exit(1)

    # ── Initialize consumer ───────────────────────────────────────────────
    consumer = TaskConsumer(redis_client)
    await consumer.ensure_consumer_group()

    # ── Set up signal handlers ────────────────────────────────────────────
    shutdown_event = asyncio.Event()

    def handle_signal(sig: int, frame=None) -> None:
        """Handle SIGTERM/SIGINT for graceful shutdown.

        IMPORTANT: Signal handlers run in the main thread's context.
        We can't do async work here, so we just set an event that
        the main loop checks.
        """
        sig_name = signal.Signals(sig).name
        logger.info("signal_received", signal=sig_name)
        shutdown_event.set()

    # Register signal handlers
    # On Windows, SIGTERM isn't available, so we only register SIGINT
    signal.signal(signal.SIGINT, handle_signal)
    if sys.platform != "win32":
        loop = asyncio.get_event_loop()
        loop.add_signal_handler(signal.SIGTERM, lambda: handle_signal(signal.SIGTERM))

    # ── Start metrics server ──────────────────────────────────────────────
    metrics_app = create_metrics_app()
    metrics_app.state.consumer_ready = True

    # Run uvicorn as an async server (not blocking)
    config = uvicorn.Config(
        metrics_app,
        host=settings.metrics_host,
        port=settings.metrics_port,
        log_level="warning",  # Quiet -- we don't need request logs for metrics scrapes
    )
    server = uvicorn.Server(config)

    # ── Run consumer + metrics server concurrently ────────────────────────
    async def run_consumer():
        """Run the consumer loop until shutdown."""
        consumer_task = asyncio.create_task(consumer.run())

        # Wait for shutdown signal
        await shutdown_event.wait()

        # Graceful shutdown
        await consumer.shutdown()

        # Cancel the consumer task if it's still running
        if not consumer_task.done():
            consumer_task.cancel()
            try:
                await consumer_task
            except asyncio.CancelledError:
                pass

    async def run_metrics_server():
        """Run the metrics server until shutdown."""
        await server.serve()

    # Run both concurrently
    consumer_task = asyncio.create_task(run_consumer())
    server_task = asyncio.create_task(run_metrics_server())

    # Wait for consumer to finish (it finishes on shutdown signal)
    await consumer_task

    # Stop the metrics server
    server.should_exit = True
    await server_task

    # Cleanup
    await redis_client.close()
    logger.info("worker_stopped", consumer=settings.consumer_name)


if __name__ == "__main__":
    asyncio.run(main())
