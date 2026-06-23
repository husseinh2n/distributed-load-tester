"""
FastAPI middleware for the orchestrator.

MIDDLEWARE EXECUTION ORDER
──────────────────────────
FastAPI/Starlette middleware executes like an onion:
  Request → Middleware1 → Middleware2 → Handler → Middleware2 → Middleware1 → Response

The LAST middleware added is the OUTERMOST layer (processes request first).
So if you add: RequestLogging, then Metrics, then CORS —
the execution order is: CORS → Metrics → RequestLogging → Handler.

Keep this in mind when ordering matters (e.g., auth before logging user IDs).
"""

from __future__ import annotations

import time

import structlog
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.requests import Request
from starlette.responses import Response

from src.orchestrator.metrics import API_REQUESTS_TOTAL, API_REQUEST_DURATION

logger = structlog.get_logger()


class RequestLoggingMiddleware(BaseHTTPMiddleware):
    """Log every request with structured fields.

    WHY STRUCTURED LOGGING?
    ───────────────────────
    Traditional logs: "GET /api/v1/tests returned 200 in 45ms"
    Structured logs: {"method": "GET", "path": "/api/v1/tests", "status": 200, "duration_ms": 45}

    Structured logs are:
    - Machine-parseable (grep, jq, Loki, Elasticsearch)
    - Filterable (show me all 5xx errors for /api/v1/tests)
    - Aggregatable (average latency by endpoint)

    In K8s, pod logs go to stdout → collected by fluentd/promtail → indexed in Loki/ELK.
    Structured JSON makes this pipeline work without custom log parsers.
    """

    async def dispatch(
        self, request: Request, call_next: RequestResponseEndpoint
    ) -> Response:
        start_time = time.perf_counter()

        # Process the request
        response = await call_next(request)

        # Calculate duration
        duration_ms = (time.perf_counter() - start_time) * 1000

        # Skip logging for health checks (they're noisy)
        if request.url.path not in ("/healthz", "/readyz", "/metrics"):
            logger.info(
                "http_request",
                method=request.method,
                path=request.url.path,
                status_code=response.status_code,
                duration_ms=round(duration_ms, 2),
                client_ip=request.client.host if request.client else "unknown",
            )

        return response


class MetricsMiddleware(BaseHTTPMiddleware):
    """Record Prometheus metrics for every request.

    This automatically tracks:
    - Request count by method/endpoint/status (Counter)
    - Request duration by method/endpoint (Histogram)

    WHY MIDDLEWARE INSTEAD OF PER-HANDLER?
    ──────────────────────────────────────
    - Consistent: every endpoint gets metrics, even new ones you forget to instrument
    - DRY: no `with metrics.timer():` boilerplate in every handler
    - Includes error responses that never reach the handler (e.g., 422 validation errors)
    """

    async def dispatch(
        self, request: Request, call_next: RequestResponseEndpoint
    ) -> Response:
        # Skip metrics collection for the metrics endpoint itself (avoid recursion)
        if request.url.path == "/metrics":
            return await call_next(request)

        start_time = time.perf_counter()
        response = await call_next(request)
        duration = time.perf_counter() - start_time

        # Normalize path to avoid high-cardinality label explosion
        # /api/v1/tests/some-uuid → /api/v1/tests/{test_id}
        path = _normalize_path(request.url.path)

        API_REQUESTS_TOTAL.labels(
            method=request.method,
            endpoint=path,
            status_code=response.status_code,
        ).inc()

        API_REQUEST_DURATION.labels(
            method=request.method,
            endpoint=path,
        ).observe(duration)

        return response


def _normalize_path(path: str) -> str:
    """Replace UUIDs in paths with placeholders to prevent label explosion.

    WITHOUT THIS:
    Each unique test_id creates a new Prometheus time series:
      loadforge_api_requests_total{endpoint="/api/v1/tests/abc-123"} 1
      loadforge_api_requests_total{endpoint="/api/v1/tests/def-456"} 1
      ... × 10,000 tests = 10,000 time series = Prometheus OOM

    WITH THIS:
      loadforge_api_requests_total{endpoint="/api/v1/tests/{test_id}"} 10000
      ... 1 time series. Crisis averted.

    This is a CRITICAL production concern called "cardinality explosion."
    """
    parts = path.strip("/").split("/")
    normalized = []
    for i, part in enumerate(parts):
        # Simple UUID detection (8-4-4-4-12 hex pattern)
        if len(part) == 36 and part.count("-") == 4:
            normalized.append("{id}")
        else:
            normalized.append(part)
    return "/" + "/".join(normalized)
