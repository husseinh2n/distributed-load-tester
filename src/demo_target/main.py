"""
LoadForge Demo Target — lightweight local HTTP service for safe load testing.

Endpoints:
  GET /healthz                  Liveness check
  GET|POST|PUT|PATCH /fast      Immediate JSON response (~2-12ms optional jitter)
  GET|POST|PUT|PATCH /slow      Configurable async delay (?ms=150, max 5000ms)
  GET|POST|PUT|PATCH /flaky     Configurable error rate (?error_rate=0.15) returning 500/503
"""

from __future__ import annotations

import asyncio
import random
import time

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse

app = FastAPI(
    title="LoadForge Demo Target",
    description="Safe local HTTP target for exercising LoadForge without hitting external services.",
    version="0.1.0",
)


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.api_route("/fast", methods=["GET", "POST", "PUT", "PATCH"])
async def fast_endpoint(request: Request) -> dict[str, object]:
    """Low-latency endpoint for throughput benchmarks."""
    delay_ms = random.uniform(2.0, 12.0)
    await asyncio.sleep(delay_ms / 1000.0)
    return {
        "endpoint": "fast",
        "method": request.method,
        "simulated_ms": round(delay_ms, 2),
        "ts": time.time(),
    }


@app.api_route("/slow", methods=["GET", "POST", "PUT", "PATCH"])
async def slow_endpoint(
    request: Request,
    ms: int = Query(default=150, ge=0, le=5000, description="Base latency in milliseconds"),
) -> dict[str, object]:
    """Configurable slow endpoint for tail-latency and timeout testing."""
    jitter = random.uniform(-0.15, 0.25) * ms
    actual_ms = max(0.0, min(5000.0, ms + jitter))
    await asyncio.sleep(actual_ms / 1000.0)
    return {
        "endpoint": "slow",
        "method": request.method,
        "simulated_ms": round(actual_ms, 2),
        "ts": time.time(),
    }


@app.api_route("/flaky", methods=["GET", "POST", "PUT", "PATCH"])
async def flaky_endpoint(
    request: Request,
    error_rate: float = Query(
        default=0.15, ge=0.0, le=1.0, description="Probability of returning HTTP 500/503"
    ),
) -> JSONResponse:
    """Flaky endpoint that randomly fails with 500/503 to test error classification."""
    delay_ms = random.uniform(8.0, 40.0)
    await asyncio.sleep(delay_ms / 1000.0)

    if random.random() < error_rate:
        status_code = random.choice([500, 503])
        return JSONResponse(
            status_code=status_code,
            content={
                "endpoint": "flaky",
                "error": "simulated_upstream_failure",
                "status_code": status_code,
                "method": request.method,
            },
        )

    return JSONResponse(
        status_code=200,
        content={
            "endpoint": "flaky",
            "status": "ok",
            "method": request.method,
            "simulated_ms": round(delay_ms, 2),
        },
    )
