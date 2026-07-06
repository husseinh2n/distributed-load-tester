"""
Unit tests for the worker's HTTP executor.

Tests focus on:
- BatchResult percentile calculations (p50, p95, p99)
- BatchResult statistics aggregation (success, failure, throughput)
- HttpExecutor integration using mock HTTP calls to verify concurrency boundaries
  and error mapping logic.
"""

import asyncio
import time
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

from src.worker.executor import BatchResult, HttpExecutor, RequestResult


# ── BatchResult Tests ─────────────────────────────────────────────────────────


def test_batch_result_percentiles():
    """Verify manual percentile calculations without numpy dependency."""
    result = BatchResult()
    # 100 mock latencies from 1ms to 100ms
    result.latencies = [float(i) / 1000.0 for i in range(1, 101)]

    # p50 (median) should be around 50ms (0.05s)
    # Our formula: index = max(0, int(n * p / 100.0) - 1)
    # len=100, p=50 -> index = 50 - 1 = 49 -> sorted_latencies[49] = 50 / 1000 = 0.05
    assert result.percentile(50) == 0.05

    # p95 should be 95ms (0.095s)
    assert result.percentile(95) == 0.095

    # p99 should be 99ms (0.099s)
    assert result.percentile(99) == 0.099


def test_batch_result_percentiles_empty():
    """Verify empty latency list returns 0.0."""
    result = BatchResult()
    assert result.percentile(95) == 0.00


def test_batch_result_rps():
    """Verify requests per second calculations."""
    result = BatchResult(
        total_requests=1000,
        started_at=100.0,
        completed_at=110.0,  # 10 seconds duration
    )
    assert result.requests_per_second == 100.0

    # Avoid division by zero
    result_zero_time = BatchResult(
        total_requests=10,
        started_at=100.0,
        completed_at=100.0,
    )
    assert result_zero_time.requests_per_second == 0.0


# ── HttpExecutor Mocked Network Tests ──────────────────────────────────────────


@pytest.mark.asyncio
async def test_executor_successful_requests():
    """Test that the HttpExecutor runs requests and aggregates success statistics."""
    executor = HttpExecutor(
        target_url="https://api.example.com",
        method="GET",
        concurrency=10,
    )

    # Mock response object
    mock_response = MagicMock(spec=httpx.Response)
    mock_response.status_code = 200
    mock_response.content = b"OK"

    # Patch client request
    with patch("httpx.AsyncClient.request", new_callable=AsyncMock) as mock_request:
        mock_request.return_value = mock_response

        # Execute 50 mock requests
        batch_result = await executor.execute(total_requests=50, test_id="test-uuid")

        # Assertions
        assert batch_result.total_requests == 50
        assert batch_result.successful == 50
        assert batch_result.failed == 0
        assert batch_result.total_bytes == 100  # 50 requests * 2 bytes ("OK")
        assert len(batch_result.latencies) == 50
        assert mock_request.call_count == 50


@pytest.mark.asyncio
async def test_executor_error_classification():
    """Verify that different HTTP errors are classified and counted correctly."""
    executor = HttpExecutor(
        target_url="https://api.example.com",
        method="POST",
        concurrency=5,
    )

    # We want to simulate:
    # - 5 successful requests (200 OK)
    # - 2 timeouts
    # - 2 connection errors
    # - 1 general error
    side_effects = []
    
    # 5 successes
    for _ in range(5):
        mock_ok = MagicMock(spec=httpx.Response)
        mock_ok.status_code = 200
        mock_ok.content = b"success"
        side_effects.append(mock_ok)

    # 2 timeouts
    side_effects.append(httpx.TimeoutException("Read timeout"))
    side_effects.append(httpx.TimeoutException("Connect timeout"))

    # 2 connection errors
    side_effects.append(httpx.ConnectError("DNS resolution failed"))
    side_effects.append(httpx.ConnectError("Connection refused"))

    # 1 generic exception
    side_effects.append(ValueError("Unexpected format"))

    with patch("httpx.AsyncClient.request", new_callable=AsyncMock) as mock_request:
        mock_request.side_effect = side_effects

        batch_result = await executor.execute(total_requests=10, test_id="test-errors-uuid")

        assert batch_result.total_requests == 10
        assert batch_result.successful == 5
        assert batch_result.failed == 5
        assert batch_result.total_bytes == 35  # 5 successes * 7 bytes ("success")
        
        # Check error distribution dictionary
        assert batch_result.errors["timeout"] == 2
        assert batch_result.errors["connection_error"] == 2
        assert batch_result.errors["valueerror"] == 1


@pytest.mark.asyncio
async def test_executor_graceful_shutdown():
    """Verify that executing stops immediately when shutdown is requested."""
    executor = HttpExecutor(
        target_url="https://api.example.com",
        concurrency=2,
    )

    # Mock request delay to simulate in-flight requests
    async def slow_request(*args, **kwargs):
        await asyncio.sleep(0.05)
        mock_ok = MagicMock(spec=httpx.Response)
        mock_ok.status_code = 200
        mock_ok.content = b"OK"
        return mock_ok

    with patch("httpx.AsyncClient.request", side_effect=slow_request):
        # We start running a task batch of 20 requests
        # We start it in a background task
        task = asyncio.create_task(executor.execute(total_requests=20, test_id="shutdown-test"))
        
        # Give it a tiny bit of time to start executing the first batch
        await asyncio.sleep(0.01)

        # Trigger shutdown
        executor.request_shutdown()

        batch_result = await task

        # In-flight requests (up to concurrency=2) might complete,
        # but the remaining requests should be marked as failed / cancelled
        assert batch_result.total_requests == 20
        # The skipped ones are classified as failures with error_type "cancelled"
        assert batch_result.errors["cancelled"] > 0
        assert batch_result.failed > 0
