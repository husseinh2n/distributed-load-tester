"""
Redis Streams broker — producer side.

WHY REDIS STREAMS (vs other patterns)?
──────────────────────────────────────
Redis has several messaging patterns:
- Pub/Sub: Fire-and-forget, messages are lost if no subscriber is listening.
- Lists (LPUSH/BRPOP): Simple queue, but no consumer groups, no message ACK.
- Streams: Append-only log with consumer groups, ACK, and message replay.

We chose Streams because:
1. CONSUMER GROUPS: Multiple worker pods can read from the same stream without
   duplicating work. Redis tracks which messages each consumer has read.
2. ACK SEMANTICS: Workers ACK messages after successful processing. If a worker
   crashes, unACK'd messages can be reclaimed by other workers (via XCLAIM).
3. PERSISTENCE: Messages survive Redis restarts (if persistence is enabled).
4. BACKPRESSURE: We can check stream length (XLEN) to measure queue depth — 
   this feeds into the autoscaler's decisions.

MESSAGE FORMAT
──────────────
Each message in the stream contains:
  - test_id: UUID of the test this batch belongs to
  - target_url: Where to send requests
  - method: HTTP method
  - batch_size: How many requests this worker should make
  - concurrency: Max concurrent requests for this batch
  - headers: JSON-encoded headers dict
  - body: Request body (if any)
  - timeout: Per-request timeout in seconds
"""

from __future__ import annotations

import json
from typing import Optional

import redis.asyncio as redis
import structlog

from src.orchestrator.config import settings

logger = structlog.get_logger()

# Stream name — all task messages go here.
# Workers read from this stream using a consumer group.
TASK_STREAM = "loadforge:tasks"
RESULT_STREAM = "loadforge:results"
CONSUMER_GROUP = "workers"


class TaskBroker:
    """Publishes load test tasks to Redis Streams.

    DESIGN: Batching Strategy
    ─────────────────────────
    If a test wants 10,000 requests with 5 workers, we DON'T publish
    10,000 individual messages. Instead, we publish 5 messages, each
    saying "do 2,000 requests at concurrency X."

    Why? Because:
    - 10,000 XADD calls = ~100ms overhead
    - 5 XADD calls = ~0.5ms overhead
    - Workers are smart enough to loop internally
    - Fewer messages = less Redis memory

    The batch_count is calculated as:
        batch_count = min(total_requests, desired_worker_count)
    Each batch gets: ceil(total_requests / batch_count) requests.
    """

    def __init__(self, redis_client: redis.Redis):
        self._redis = redis_client

    async def ensure_consumer_group(self) -> None:
        """Create the consumer group if it doesn't exist.

        MKSTREAM creates the stream if it doesn't exist.
        '$' means "start reading from new messages only" — we don't
        want workers to replay historical tasks on startup.

        WHY TRY/EXCEPT INSTEAD OF CHECK-THEN-CREATE?
        ──────────────────────────────────────────────
        Race condition: two orchestrator pods starting simultaneously
        could both check "group doesn't exist" and both try to create it.
        The second one would fail. Try/except handles this gracefully.
        """
        try:
            await self._redis.xgroup_create(
                name=TASK_STREAM,
                groupname=CONSUMER_GROUP,
                id="0",  # Start from beginning for new groups
                mkstream=True,
            )
            logger.info("consumer_group_created", group=CONSUMER_GROUP)
        except redis.ResponseError as e:
            if "BUSYGROUP" in str(e):
                # Group already exists — this is fine
                logger.debug("consumer_group_exists", group=CONSUMER_GROUP)
            else:
                raise

    async def publish_tasks(
        self,
        test_id: str,
        target_url: str,
        method: str,
        total_requests: int,
        concurrency: int,
        headers: Optional[dict] = None,
        body: Optional[str] = None,
        timeout: float = 10.0,
        batch_count: int = 5,
    ) -> list[str]:
        """Split a test into batches and publish to the task stream.

        Returns a list of message IDs for tracking.
        """
        if total_requests <= 0 or batch_count <= 0:
            return []

        # Calculate actual batch count so total_batches always matches published messages
        actual_batches = min(total_requests, batch_count)
        base_batch_size = total_requests // actual_batches
        remainder = total_requests % actual_batches

        message_ids = []
        for i in range(actual_batches):
            # Spread remainder across first N batches (avoids one batch getting all extra)
            batch_size = base_batch_size + (1 if i < remainder else 0)
            if batch_size == 0:
                continue

            message = {
                "test_id": test_id,
                "target_url": target_url,
                "method": method,
                "batch_size": str(batch_size),
                "concurrency": str(concurrency),
                "headers": json.dumps(headers or {}),
                "body": body or "",
                "timeout": str(timeout),
                "batch_index": str(i),
                "total_batches": str(actual_batches),
            }

            msg_id = await self._redis.xadd(TASK_STREAM, message)
            message_ids.append(msg_id)

        logger.info(
            "tasks_published",
            test_id=test_id,
            batch_count=len(message_ids),
            total_requests=total_requests,
        )
        return message_ids

    async def get_queue_depth(self) -> int:
        """Get the number of unprocessed + pending messages for the worker group.

        Uses XINFO GROUPS (lag + pending) so already-ACKed historical entries in
        the stream do not inflate queue depth and confuse the autoscaler.
        Falls back to XLEN if group info is unavailable.
        """
        try:
            groups = await self._redis.xinfo_groups(TASK_STREAM)
            for group in groups:
                if group.get("name") == CONSUMER_GROUP:
                    # Redis 7+ returns `lag` (can be None if entries were trimmed)
                    lag = int(group.get("lag") or 0)
                    pending = int(group.get("pending") or 0)
                    return lag + pending
        except (redis.ResponseError, AttributeError):
            pass

        try:
            length = await self._redis.xlen(TASK_STREAM)
            return int(length)
        except redis.ResponseError:
            return 0
