"""
Unit tests for the task broker.

Tests focus on:
- ensure_consumer_group idempotent creation behavior
- publish_tasks division/batching logic
- get_queue_depth query wrapper
"""

import json
from unittest.mock import AsyncMock, MagicMock, call

import pytest
import redis.asyncio as redis

from src.orchestrator.services.broker import TaskBroker, TASK_STREAM, CONSUMER_GROUP


@pytest.mark.asyncio
async def test_ensure_consumer_group_creates_new():
    """Verify that group creation is triggered with correct default settings."""
    mock_redis = MagicMock(spec=redis.Redis)
    mock_redis.xgroup_create = AsyncMock()

    broker = TaskBroker(mock_redis)
    await broker.ensure_consumer_group()

    mock_redis.xgroup_create.assert_called_once_with(
        name=TASK_STREAM,
        groupname=CONSUMER_GROUP,
        id="0",
        mkstream=True
    )


@pytest.mark.asyncio
async def test_ensure_consumer_group_already_exists():
    """Verify that BUSYGROUP errors from Redis are caught and ignored."""
    mock_redis = MagicMock(spec=redis.Redis)
    mock_redis.xgroup_create = AsyncMock()
    
    # Simulate Redis throwing a BUSYGROUP error (group already exists)
    mock_redis.xgroup_create.side_effect = redis.ResponseError("BUSYGROUP Consumer Group name already exists")

    broker = TaskBroker(mock_redis)
    # This call should not raise an exception
    await broker.ensure_consumer_group()

    mock_redis.xgroup_create.assert_called_once()


@pytest.mark.asyncio
async def test_ensure_consumer_group_raises_other_errors():
    """Verify that other Redis errors are propagated."""
    mock_redis = MagicMock(spec=redis.Redis)
    mock_redis.xgroup_create = AsyncMock()
    mock_redis.xgroup_create.side_effect = redis.ResponseError("NOAUTH Authentication required")

    broker = TaskBroker(mock_redis)
    with pytest.raises(redis.ResponseError) as exc_info:
        await broker.ensure_consumer_group()
    
    assert "NOAUTH" in str(exc_info.value)


@pytest.mark.asyncio
async def test_publish_tasks_batching():
    """Test task dividing algorithm to ensure requests are spread evenly across batches."""
    mock_redis = MagicMock(spec=redis.Redis)
    mock_redis.xadd = AsyncMock(return_value="12345-0")

    broker = TaskBroker(mock_redis)

    test_id = "test-uuid"
    target_url = "https://example.com/api"
    method = "POST"
    total_requests = 1003
    concurrency = 50
    headers = {"Authorization": "Bearer token"}
    body = "payload"
    timeout = 5.0
    batch_count = 3

    # We expect 1003 requests to be distributed across 3 batches:
    # 1003 // 3 = 334. Remainder = 1.
    # Batch 0: 334 + 1 = 335
    # Batch 1: 334 + 0 = 334
    # Batch 2: 334 + 0 = 334
    msg_ids = await broker.publish_tasks(
        test_id=test_id,
        target_url=target_url,
        method=method,
        total_requests=total_requests,
        concurrency=concurrency,
        headers=headers,
        body=body,
        timeout=timeout,
        batch_count=batch_count
    )

    assert len(msg_ids) == 3
    assert msg_ids == ["12345-0", "12345-0", "12345-0"]
    assert mock_redis.xadd.call_count == 3

    # Inspect call arguments
    calls = mock_redis.xadd.call_args_list
    
    # Check Batch 0
    args_0, kwargs_0 = calls[0]
    assert args_0[0] == TASK_STREAM
    assert args_0[1]["test_id"] == test_id
    assert args_0[1]["target_url"] == target_url
    assert args_0[1]["method"] == method
    assert args_0[1]["batch_size"] == "335"  # Gets the remainder
    assert args_0[1]["concurrency"] == "50"
    assert json.loads(args_0[1]["headers"]) == headers
    assert args_0[1]["body"] == body
    assert args_0[1]["timeout"] == "5.0"
    assert args_0[1]["batch_index"] == "0"
    assert args_0[1]["total_batches"] == "3"

    # Check Batch 1
    args_1, kwargs_1 = calls[1]
    assert args_1[1]["batch_size"] == "334"
    assert args_1[1]["batch_index"] == "1"

    # Check Batch 2
    args_2, kwargs_2 = calls[2]
    assert args_2[1]["batch_size"] == "334"
    assert args_2[1]["batch_index"] == "2"


@pytest.mark.asyncio
async def test_publish_tasks_clamps_total_batches_when_requests_lt_batch_count():
    """Verify total_batches matches actual published messages when total_requests < batch_count."""
    mock_redis = MagicMock(spec=redis.Redis)
    mock_redis.xadd = AsyncMock(side_effect=["1-0", "2-0"])

    broker = TaskBroker(mock_redis)
    msg_ids = await broker.publish_tasks(
        test_id="small-test",
        target_url="https://example.com",
        method="GET",
        total_requests=2,
        concurrency=10,
        batch_count=5,
    )

    assert len(msg_ids) == 2
    for call_args in mock_redis.xadd.call_args_list:
        assert call_args[0][1]["total_batches"] == "2"
        assert call_args[0][1]["batch_size"] == "1"


@pytest.mark.asyncio
async def test_get_queue_depth_from_consumer_group():
    """Verify queue depth uses consumer group lag + pending."""
    mock_redis = MagicMock(spec=redis.Redis)
    mock_redis.xinfo_groups = AsyncMock(
        return_value=[
            {"name": "other-group", "lag": 99, "pending": 5},
            {"name": CONSUMER_GROUP, "lag": 7, "pending": 3},
        ]
    )
    mock_redis.xlen = AsyncMock(return_value=500)

    broker = TaskBroker(mock_redis)
    depth = await broker.get_queue_depth()

    assert depth == 10
    mock_redis.xinfo_groups.assert_called_once_with(TASK_STREAM)
    mock_redis.xlen.assert_not_called()


@pytest.mark.asyncio
async def test_get_queue_depth_fallback_to_xlen():
    """Verify xlen fallback is used when xinfo_groups fails or group is absent."""
    mock_redis = MagicMock(spec=redis.Redis)
    mock_redis.xinfo_groups = AsyncMock(side_effect=redis.ResponseError("no such key"))
    mock_redis.xlen = AsyncMock(return_value=12)

    broker = TaskBroker(mock_redis)
    depth = await broker.get_queue_depth()

    assert depth == 12
    mock_redis.xlen.assert_called_once_with(TASK_STREAM)


@pytest.mark.asyncio
async def test_get_queue_depth_error_handling():
    """Verify that get_queue_depth returns 0 on Redis error instead of crashing."""
    mock_redis = MagicMock(spec=redis.Redis)
    mock_redis.xinfo_groups = AsyncMock(side_effect=redis.ResponseError("Generic error"))
    mock_redis.xlen = AsyncMock(side_effect=redis.ResponseError("Generic error"))

    broker = TaskBroker(mock_redis)
    depth = await broker.get_queue_depth()

    assert depth == 0
