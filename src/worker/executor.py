"""
Async HTTP load executor -- the engine that fires concurrent requests.

THIS IS THE HEART OF THE LOAD TESTER. Understanding this file means
understanding asyncio concurrency, connection pooling, and backpressure.

HOW ASYNCIO CONCURRENCY WORKS (important for learning)
──────────────────────────────────────────────────────
Python has the GIL (Global Interpreter Lock), which means only one thread
can execute Python bytecode at a time. So how do we send 1000 concurrent
HTTP requests?

The answer is COOPERATIVE MULTITASKING via asyncio:
1. We create 1000 coroutines (async functions)
2. Each coroutine sends an HTTP request and then YIELDS control while
   waiting for the response (at the `await` keyword)
3. While coroutine A is waiting for its response, the event loop runs
   coroutine B, C, D, etc.
4. When A's response arrives, the event loop resumes A

This works because HTTP requests are I/O-bound -- the CPU is idle 99%
of the time, waiting for network responses. asyncio lets us use that
idle time to manage thousands of concurrent connections.

THE SEMAPHORE PATTERN
─────────────────────
If we fire 10,000 requests simultaneously:
- We'd open 10,000 TCP connections at once
- The OS might run out of file descriptors
- The target server might refuse connections
- Memory usage would spike

Instead, we use an asyncio.Semaphore as a concurrency limiter:
- Semaphore(50) means at most 50 requests are in-flight at any time
- Request 51 waits until one of the first 50 completes
- This is BACKPRESSURE -- we don't overwhelm the target or ourselves

This is the same pattern used by production tools like k6 and Locust.

CONNECTION POOLING (httpx)
──────────────────────────
httpx.AsyncClient maintains a connection pool internally:
- TCP connections are reused across requests (HTTP keep-alive)
- No TCP handshake overhead for subsequent requests to the same host
- Connection pool size is bounded by `limits` parameter

Without pooling: 10,000 requests = 10,000 TCP handshakes = ~3 seconds overhead
With pooling:    10,000 requests = ~50 TCP connections reused = ~0.05 seconds overhead
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from typing import Optional

import httpx
import structlog

from src.worker.metrics import (
    ACTIVE_CONNECTIONS,
    BYTES_RECEIVED,
    ERRORS_TOTAL,
    REQUEST_DURATION,
    REQUESTS_TOTAL,
)

logger = structlog.get_logger()


# ── Result Types ──────────────────────────────────────────────────────────────


@dataclass
class RequestResult:
    """Result of a single HTTP request.

    We collect these to compute batch-level aggregates (p50, p95, p99)
    that get reported back to the orchestrator.
    """

    status_code: int = 0
    latency_seconds: float = 0.0
    bytes_received: int = 0
    error: Optional[str] = None
    error_type: Optional[str] = None

    @property
    def is_success(self) -> bool:
        return 200 <= self.status_code < 400 and self.error is None

    @property
    def status_class(self) -> str:
        """Collapse status codes into classes for metric labels.

        200-299 -> '2xx', 300-399 -> '3xx', etc.
        This prevents label cardinality explosion while still being useful.
        """
        if self.error:
            return "error"
        return f"{self.status_code // 100}xx"


@dataclass
class BatchResult:
    """Aggregated result of an entire task batch.

    This is what gets reported back to the orchestrator and eventually
    stored in PostgreSQL as a TestResult.
    """

    test_id: str = ""
    batch_index: int = 0
    total_requests: int = 0
    successful: int = 0
    failed: int = 0
    latencies: list[float] = field(default_factory=list)
    total_bytes: int = 0
    errors: dict[str, int] = field(default_factory=dict)
    started_at: float = 0.0
    completed_at: float = 0.0

    @property
    def duration_seconds(self) -> float:
        return self.completed_at - self.started_at

    @property
    def requests_per_second(self) -> float:
        if self.duration_seconds <= 0:
            return 0.0
        return self.total_requests / self.duration_seconds

    def percentile(self, p: float) -> float:
        """Calculate a latency percentile.

        WHY NOT numpy?
        ──────────────
        Adding numpy to the worker image adds ~30MB. For a simple
        percentile calculation on a sorted list, we don't need it.
        The formula: index = ceil(p/100 * n) - 1
        """
        if not self.latencies:
            return 0.0
        sorted_latencies = sorted(self.latencies)
        index = max(0, int(len(sorted_latencies) * p / 100.0) - 1)
        return sorted_latencies[index]


# ── Executor ──────────────────────────────────────────────────────────────────


class HttpExecutor:
    """Executes a batch of concurrent HTTP requests.

    LIFECYCLE:
    1. Create executor with target config
    2. Call execute() -- fires all requests with bounded concurrency
    3. Returns a BatchResult with aggregated stats

    The executor is single-use per batch. Create a new one for each task.
    """

    def __init__(
        self,
        target_url: str,
        method: str = "GET",
        headers: Optional[dict[str, str]] = None,
        body: Optional[str] = None,
        timeout_seconds: float = 10.0,
        concurrency: int = 50,
    ):
        self.target_url = target_url
        self.method = method.upper()
        self.headers = headers or {}
        self.body = body
        self.timeout_seconds = timeout_seconds
        self.concurrency = concurrency

        # The semaphore limits concurrent in-flight requests.
        # This is the BACKPRESSURE mechanism.
        self._semaphore = asyncio.Semaphore(concurrency)

        # Shutdown flag -- checked by each request coroutine.
        # If set, pending requests are skipped (graceful stop).
        self._shutdown = asyncio.Event()

    async def execute(self, total_requests: int, test_id: str = "") -> BatchResult:
        """Fire `total_requests` concurrent HTTP requests.

        IMPLEMENTATION STRATEGY:
        ────────────────────────
        We use asyncio.gather() with a semaphore, NOT a task pool.
        
        Why gather + semaphore?
        - gather() creates all coroutines upfront (lightweight, ~200 bytes each)
        - The semaphore gates EXECUTION, not creation
        - If a request fails, others continue (return_exceptions=True equivalent
          via our try/except in _send_single_request)
        
        Alternative: asyncio.Queue + N worker tasks
        - More complex, harder to reason about completion
        - Better for infinite streams (not our case -- we have a fixed count)
        - We'd use this if batch_size were unbounded

        Alternative: asyncio.TaskGroup (Python 3.11+)
        - Cancels all tasks if one fails (not what we want)
        - Better for "all-or-nothing" scenarios
        """
        result = BatchResult(
            test_id=test_id,
            total_requests=total_requests,
            started_at=time.time(),
        )

        # Configure httpx client with connection pooling
        # limits.max_connections = total connection pool size
        # limits.max_keepalive_connections = idle connections to keep warm
        limits = httpx.Limits(
            max_connections=self.concurrency,
            max_keepalive_connections=min(self.concurrency, 100),
        )
        timeout = httpx.Timeout(
            timeout=self.timeout_seconds,
            connect=5.0,  # Connection establishment timeout (separate from read)
        )

        async with httpx.AsyncClient(
            limits=limits,
            timeout=timeout,
            follow_redirects=True,
            # HTTP/2 would be nice but adds complexity.
            # HTTP/1.1 with keep-alive is sufficient for load testing.
            http2=False,
        ) as client:
            # Create all request coroutines
            tasks = [
                self._send_single_request(client, i, test_id)
                for i in range(total_requests)
            ]

            # Fire them all -- semaphore limits actual concurrency
            request_results = await asyncio.gather(*tasks)

        # Aggregate results
        for req_result in request_results:
            if req_result.is_success:
                result.successful += 1
            else:
                result.failed += 1
                if req_result.error_type:
                    result.errors[req_result.error_type] = (
                        result.errors.get(req_result.error_type, 0) + 1
                    )
            result.latencies.append(req_result.latency_seconds)
            result.total_bytes += req_result.bytes_received

        result.completed_at = time.time()

        logger.info(
            "batch_completed",
            test_id=test_id,
            total=total_requests,
            successful=result.successful,
            failed=result.failed,
            rps=round(result.requests_per_second, 1),
            p50_ms=round(result.percentile(50) * 1000, 1),
            p99_ms=round(result.percentile(99) * 1000, 1),
            duration_s=round(result.duration_seconds, 2),
        )

        return result

    async def _send_single_request(
        self,
        client: httpx.AsyncClient,
        request_index: int,
        test_id: str,
    ) -> RequestResult:
        """Send a single HTTP request with semaphore-bounded concurrency.

        ERROR CLASSIFICATION
        ────────────────────
        We classify errors into types so the results dashboard can show
        useful breakdowns:
        - timeout: Target took too long to respond
        - connection_error: Target refused connection or DNS failure
        - ssl_error: TLS handshake failed
        - too_many_redirects: Redirect loop detected
        - unknown: Unexpected error

        Each error type suggests a different root cause:
        - timeout → target is overloaded (which is what we're testing!)
        - connection_error → target is down or we hit connection limits
        - ssl_error → certificate issue
        """
        # Check if shutdown was requested (graceful stop)
        if self._shutdown.is_set():
            return RequestResult(error="shutdown", error_type="cancelled")

        # Semaphore: wait if concurrency slots are full
        async with self._semaphore:
            if self._shutdown.is_set():
                return RequestResult(error="shutdown", error_type="cancelled")
            ACTIVE_CONNECTIONS.inc()
            start_time = time.perf_counter()

            try:
                response = await client.request(
                    method=self.method,
                    url=self.target_url,
                    headers=self.headers,
                    content=self.body if self.body else None,
                )

                latency = time.perf_counter() - start_time
                content_length = len(response.content)

                result = RequestResult(
                    status_code=response.status_code,
                    latency_seconds=latency,
                    bytes_received=content_length,
                )

                # Record Prometheus metrics
                REQUESTS_TOTAL.labels(
                    test_id=test_id,
                    method=self.method,
                    status_class=result.status_class,
                ).inc()
                REQUEST_DURATION.labels(test_id=test_id).observe(latency)
                BYTES_RECEIVED.labels(test_id=test_id).inc(content_length)

                return result

            except httpx.TimeoutException:
                latency = time.perf_counter() - start_time
                ERRORS_TOTAL.labels(test_id=test_id, error_type="timeout").inc()
                return RequestResult(
                    latency_seconds=latency,
                    error="Request timed out",
                    error_type="timeout",
                )

            except httpx.ConnectError:
                latency = time.perf_counter() - start_time
                ERRORS_TOTAL.labels(test_id=test_id, error_type="connection_error").inc()
                return RequestResult(
                    latency_seconds=latency,
                    error="Connection failed",
                    error_type="connection_error",
                )

            except httpx.TooManyRedirects:
                latency = time.perf_counter() - start_time
                ERRORS_TOTAL.labels(test_id=test_id, error_type="too_many_redirects").inc()
                return RequestResult(
                    latency_seconds=latency,
                    error="Too many redirects",
                    error_type="too_many_redirects",
                )

            except Exception as e:
                latency = time.perf_counter() - start_time
                error_type = type(e).__name__.lower()
                ERRORS_TOTAL.labels(test_id=test_id, error_type=error_type).inc()
                logger.warning(
                    "request_error",
                    test_id=test_id,
                    request_index=request_index,
                    error=str(e),
                    error_type=error_type,
                )
                return RequestResult(
                    latency_seconds=latency,
                    error=str(e),
                    error_type=error_type,
                )

            finally:
                ACTIVE_CONNECTIONS.dec()

    def request_shutdown(self) -> None:
        """Signal all pending requests to stop.

        Called during graceful shutdown. In-flight requests will complete,
        but new ones won't start.
        """
        self._shutdown.set()
