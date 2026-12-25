"""
Redis-backed rate limiting for the LoadForge API.

WHY RATE LIMITING?
──────────────────
Even with API key authentication, a legitimate (or compromised) key could
be used to flood the API with test creation requests, causing:
1. Database exhaustion (thousands of test records)
2. Redis queue overflow (millions of task messages)
3. Worker fleet maxing out (autoscaler creates max pods)
4. Monitoring noise (Prometheus/Grafana overwhelmed)

Rate limiting caps the damage any single client can do per time window.

ALGORITHM: Sliding Window Counter
──────────────────────────────────
We use Redis INCR + EXPIRE for a fixed-window counter per IP address.
This is simpler than a true sliding window but effective enough:

  Key: "ratelimit:{client_ip}:{window_start}"
  Value: request count in this window
  TTL: window_seconds (auto-cleanup)

TRADE-OFF: Fixed Window vs Sliding Window vs Token Bucket
─────────────────────────────────────────────────────────
| Algorithm       | Pros                    | Cons                        |
|────────────────|─────────────────────────|─────────────────────────────|
| Fixed window    | Simple, 1 Redis op      | Burst at window boundaries  |
| Sliding window  | Smooth limiting         | More complex, 2+ Redis ops  |
| Token bucket    | Allows controlled burst | State per client in memory  |

Fixed window is correct for our scale and complexity budget.
"""

from __future__ import annotations

import time

import structlog
from fastapi import Request
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.responses import JSONResponse, Response

from src.orchestrator.config import settings
from src.orchestrator.metrics import RATE_LIMIT_HITS_TOTAL

logger = structlog.get_logger()

# Paths that are never rate-limited
_EXEMPT_PATHS = frozenset({
    "/healthz",
    "/readyz",
    "/metrics",
    "/docs",
    "/redoc",
    "/openapi.json",
})


class RateLimitMiddleware(BaseHTTPMiddleware):
    """Apply rate limiting to API endpoints using Redis.

    Skips health checks, metrics, and documentation endpoints.
    Rate limit info is returned in response headers:
      X-RateLimit-Limit: max requests per window
      X-RateLimit-Remaining: requests left in current window
      X-RateLimit-Reset: seconds until window resets
    """

    async def dispatch(
        self, request: Request, call_next: RequestResponseEndpoint
    ) -> Response:
        # Skip rate limiting if disabled
        if not settings.rate_limit_enabled:
            return await call_next(request)

        # Skip exempt paths
        if request.url.path in _EXEMPT_PATHS:
            return await call_next(request)

        # Skip non-API paths (metrics app, etc.)
        if not request.url.path.startswith("/api/"):
            return await call_next(request)

        # Get client identifier (IP address)
        client_ip = request.client.host if request.client else "unknown"

        # Check rate limit
        try:
            allowed, remaining, reset_at = await self._check_rate_limit(
                request, client_ip
            )
        except Exception as e:
            # If Redis is down, allow the request (fail-open)
            # TRADE-OFF: fail-open vs fail-closed
            # - Fail-open: Redis outage doesn't break the API, but rate limiting stops
            # - Fail-closed: Redis outage blocks ALL requests — terrible for availability
            # We fail-open because availability > rate limiting during an outage.
            logger.error("rate_limit_check_failed", error=str(e), client_ip=client_ip)
            return await call_next(request)

        if not allowed:
            logger.warning(
                "rate_limit_exceeded",
                client_ip=client_ip,
                path=request.url.path,
            )
            RATE_LIMIT_HITS_TOTAL.labels(client_ip=client_ip).inc()
            return JSONResponse(
                status_code=429,
                content={
                    "detail": f"Rate limit exceeded. Try again in {reset_at} seconds."
                },
                headers={
                    "X-RateLimit-Limit": str(settings.rate_limit_requests_per_minute),
                    "X-RateLimit-Remaining": "0",
                    "X-RateLimit-Reset": str(reset_at),
                    "Retry-After": str(reset_at),
                },
            )

        # Process request and add rate limit headers
        response = await call_next(request)
        response.headers["X-RateLimit-Limit"] = str(
            settings.rate_limit_requests_per_minute
        )
        response.headers["X-RateLimit-Remaining"] = str(remaining)
        response.headers["X-RateLimit-Reset"] = str(reset_at)
        return response

    async def _check_rate_limit(
        self, request: Request, client_ip: str
    ) -> tuple[bool, int, int]:
        """Check if the client is within their rate limit.

        Returns:
            (allowed, remaining, seconds_until_reset)
        """
        redis_client = request.app.state.redis
        window_seconds = 60  # 1-minute windows
        max_requests = settings.rate_limit_requests_per_minute

        # Calculate current window
        now = int(time.time())
        window_start = now - (now % window_seconds)
        window_key = f"ratelimit:{client_ip}:{window_start}"

        # Atomic increment + set TTL
        # INCR returns the new value after incrementing
        pipe = redis_client.pipeline()
        pipe.incr(window_key)
        pipe.expire(window_key, window_seconds + 1)  # +1 to handle edge cases
        results = await pipe.execute()

        current_count = results[0]
        remaining = max(0, max_requests - current_count)
        reset_at = window_seconds - (now - window_start)

        return current_count <= max_requests, remaining, reset_at
