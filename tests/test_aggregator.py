"""
Unit tests for the orchestrator's ResultsAggregator service.
"""

import json
import uuid
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.orchestrator.models.schemas import TestStatus
from src.orchestrator.services.aggregator import (
    AGGREGATOR_GROUP,
    BATCH_HASH_PREFIX,
    FINALIZE_LOCK_PREFIX,
    RESULT_STREAM,
    ResultsAggregator,
)


def test_aggregate_batches_combines_metrics():
    """Verify totals, weighted latencies, max p99, error merge, and overall RPS."""
    test_id = uuid.uuid4()
    batches = [
        {
            "test_id": str(test_id),
            "batch_index": "0",
            "total_batches": "2",
            "total_requests": "100",
            "successful": "95",
            "failed": "5",
            "total_bytes": "1000",
            "rps": "50.0",
            "avg_ms": "20.0",
            "p50_ms": "18.0",
            "p95_ms": "40.0",
            "p99_ms": "80.0",
            "errors": json.dumps({"timeout": 3, "connection_error": 2}),
            "started_at": "1000.0",
            "completed_at": "1002.0",
        },
        {
            "test_id": str(test_id),
            "batch_index": "1",
            "total_batches": "2",
            "total_requests": "300",
            "successful": "290",
            "failed": "10",
            "total_bytes": "3000",
            "rps": "75.0",
            "avg_ms": "40.0",
            "p50_ms": "34.0",
            "p95_ms": "80.0",
            "p99_ms": "150.0",
            "errors": json.dumps({"timeout": 7, "http_5xx": 3}),
            "started_at": "1000.0",
            "completed_at": "1004.0",
        },
    ]

    result = ResultsAggregator._aggregate_batches(test_id, batches)

    assert result.test_id == test_id
    assert result.total_requests_sent == 400
    assert result.successful_requests == 385
    assert result.failed_requests == 15
    assert result.total_bytes_received == 4000
    # Weighted avg: (20*100 + 40*300) / 400 = 35.0
    assert result.avg_latency_ms == 35.0
    # Weighted p50: (18*100 + 34*300) / 400 = 30.0
    assert result.p50_latency_ms == 30.0
    # Weighted p95: (40*100 + 80*300) / 400 = 70.0
    assert result.p95_latency_ms == 70.0
    # Conservative max p99 across worker pods
    assert result.p99_latency_ms == 150.0
    # Overall RPS: 400 / (1004 - 1000) = 100.0
    assert result.requests_per_second == 100.0
    assert result.error_distribution == {
        "timeout": 10,
        "connection_error": 2,
        "http_5xx": 3,
    }


@pytest.mark.asyncio
async def test_process_result_message_buffers_partial_batch():
    """Partial batches should be buffered in Redis and ACKed without finalizing."""
    mock_redis = MagicMock()
    mock_redis.hset = AsyncMock()
    mock_redis.expire = AsyncMock()
    mock_redis.xack = AsyncMock()
    mock_redis.hlen = AsyncMock(return_value=1)
    mock_redis.set = AsyncMock()

    mock_store = MagicMock()
    mock_store.save_result = AsyncMock()

    aggregator = ResultsAggregator(mock_redis, mock_store, consumer_name="agg-1")
    test_id = str(uuid.uuid4())
    msg = {
        "test_id": test_id,
        "batch_index": "0",
        "total_batches": "2",
        "total_requests": "50",
        "successful": "50",
        "failed": "0",
        "total_bytes": "500",
        "rps": "25.0",
        "avg_ms": "12.0",
        "p50_ms": "10.0",
        "p95_ms": "20.0",
        "p99_ms": "35.0",
        "errors": "{}",
        "started_at": "100.0",
        "completed_at": "102.0",
    }

    await aggregator.process_result_message("1-0", msg)

    mock_redis.hset.assert_awaited_once()
    mock_redis.xack.assert_awaited_once_with(RESULT_STREAM, AGGREGATOR_GROUP, "1-0")
    mock_redis.set.assert_not_awaited()
    mock_store.save_result.assert_not_awaited()


@pytest.mark.asyncio
async def test_process_result_message_finalizes_on_last_batch():
    """Receiving the final batch acquires lock, saves TestResult, and marks COMPLETED."""
    test_id = str(uuid.uuid4())
    batch_0 = {
        "test_id": test_id,
        "batch_index": "0",
        "total_batches": "2",
        "total_requests": "50",
        "successful": "49",
        "failed": "1",
        "total_bytes": "500",
        "rps": "25.0",
        "avg_ms": "15.0",
        "p50_ms": "12.0",
        "p95_ms": "28.0",
        "p99_ms": "42.0",
        "errors": json.dumps({"timeout": 1}),
        "started_at": "100.0",
        "completed_at": "102.0",
    }
    batch_1 = {
        **batch_0,
        "batch_index": "1",
        "successful": "50",
        "failed": "0",
        "errors": "{}",
    }

    mock_redis = MagicMock()
    mock_redis.hset = AsyncMock()
    mock_redis.expire = AsyncMock()
    mock_redis.xack = AsyncMock()
    mock_redis.hlen = AsyncMock(return_value=2)
    mock_redis.set = AsyncMock(return_value=True)
    mock_redis.hgetall = AsyncMock(
        return_value={"0": json.dumps(batch_0), "1": json.dumps(batch_1)}
    )
    mock_redis.delete = AsyncMock()

    mock_test = MagicMock()
    mock_test.status = TestStatus.RUNNING.value

    mock_store = MagicMock()
    mock_store.save_result = AsyncMock()
    mock_store.get_test = AsyncMock(return_value=mock_test)
    mock_store.update_test_status = AsyncMock()

    aggregator = ResultsAggregator(mock_redis, mock_store, consumer_name="agg-1")
    await aggregator.process_result_message("2-0", batch_1)

    mock_redis.set.assert_awaited_once()
    assert mock_redis.set.call_args[0][0] == f"{FINALIZE_LOCK_PREFIX}{test_id}"
    mock_store.save_result.assert_awaited_once()
    saved = mock_store.save_result.call_args[0][0]
    assert saved.total_requests_sent == 100
    assert saved.successful_requests == 99
    assert saved.failed_requests == 1
    mock_store.update_test_status.assert_awaited_once_with(
        uuid.UUID(test_id), TestStatus.COMPLETED
    )
    mock_redis.delete.assert_awaited_once_with(f"{BATCH_HASH_PREFIX}{test_id}")


@pytest.mark.asyncio
async def test_process_result_message_skips_when_lock_not_acquired():
    """Multi-replica idempotency: if SET NX returns False, skip save_result."""
    test_id = str(uuid.uuid4())
    msg = {
        "test_id": test_id,
        "batch_index": "0",
        "total_batches": "1",
        "total_requests": "10",
        "successful": "10",
        "failed": "0",
        "total_bytes": "100",
        "rps": "10.0",
        "avg_ms": "5.0",
        "p50_ms": "5.0",
        "p95_ms": "8.0",
        "p99_ms": "12.0",
        "errors": "{}",
        "started_at": "100.0",
        "completed_at": "101.0",
    }

    mock_redis = MagicMock()
    mock_redis.hset = AsyncMock()
    mock_redis.expire = AsyncMock()
    mock_redis.xack = AsyncMock()
    mock_redis.hlen = AsyncMock(return_value=1)
    mock_redis.set = AsyncMock(return_value=False)
    mock_redis.delete = AsyncMock()

    mock_store = MagicMock()
    mock_store.save_result = AsyncMock()

    aggregator = ResultsAggregator(mock_redis, mock_store, consumer_name="agg-2")
    await aggregator.process_result_message("1-0", msg)

    mock_store.save_result.assert_not_awaited()
    mock_redis.delete.assert_not_awaited()
