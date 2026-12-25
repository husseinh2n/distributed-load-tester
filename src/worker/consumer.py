"""
Redis Streams consumer -- pulls task batches and dispatches them to the executor.

CONSUMER GROUP MECHANICS (core learning topic)
──────────────────────────────────────────────
Redis Streams consumer groups are how we distribute work across workers
WITHOUT duplication. Here's how it works:

1. The orchestrator publishes tasks to stream "loadforge:tasks"
2. All workers join consumer group "workers"
3. When worker-A calls XREADGROUP, Redis gives it a message that
   NO OTHER worker in the group will receive
4. Worker-A processes the message and calls XACK
5. If worker-A crashes before ACK, the message stays in the
   Pending Entries List (PEL) and can be claimed by worker-B

XREADGROUP vs XREAD
───────────────────
- XREAD: Every consumer sees every message (fan-out / broadcast)
- XREADGROUP: Each message goes to exactly one consumer (fan-out / work distribution)

We use XREADGROUP because each task batch should be processed by
exactly one worker. Duplicate processing would send 2x the load
to the target.

PENDING ENTRY LIST (PEL)
────────────────────────
When a consumer reads a message, it enters the PEL. The message
stays there until ACK'd. If the consumer crashes:

  1. Other consumers can call XAUTOCLAIM to take over messages
     that have been pending longer than a threshold
  2. This provides at-least-once delivery semantics
  3. Messages may be processed twice if a consumer crashes after
     processing but before ACK -- the target sees duplicate requests,
     which is acceptable for load testing (not for banking!)

GRACEFUL SHUTDOWN
─────────────────
When K8s sends SIGTERM:
1. We stop reading new messages from the stream
2. We wait for the current batch (if any) to finish
3. We ACK all processed messages
4. Then we exit

This is critical because:
- If we exit immediately, the current batch's messages stay in PEL
- Those messages will be reclaimed and RE-PROCESSED by another worker
- The target gets duplicate load (which could be significant)

The terminationGracePeriodSeconds in the K8s Deployment gives us
time to drain (default: 30 seconds).
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import Optional

import redis.asyncio as aioredis
import structlog

from src.worker.config import settings
from src.worker.executor import BatchResult, HttpExecutor
from src.worker.metrics import (
    BATCH_PROCESSING_DURATION,
    BATCHES_PROCESSED,
    WORKER_IDLE,
)

logger = structlog.get_logger()


class TaskConsumer:
    """Consumes task batches from Redis Streams and dispatches to the executor.

    LIFECYCLE:
    1. connect() -- establish Redis connection, ensure consumer group
    2. run() -- main loop: read tasks, execute, ACK, repeat
    3. shutdown() -- stop the loop, drain in-flight work, disconnect
    """

    def __init__(self, redis_client: aioredis.Redis):
        self._redis = redis_client
        self._running = False
        self._current_executor: Optional[HttpExecutor] = None

        # Track the current batch for graceful shutdown
        self._processing_batch = asyncio.Event()

    async def ensure_consumer_group(self) -> None:
        """Create consumer group if it doesn't exist.

        Same logic as the orchestrator's broker -- idempotent creation.
        Both orchestrator and worker try to create the group because
        either one might start first.
        """
        try:
            await self._redis.xgroup_create(
                name=settings.task_stream,
                groupname=settings.consumer_group,
                id="0",
                mkstream=True,
            )
            logger.info("consumer_group_created", group=settings.consumer_group)
        except aioredis.ResponseError as e:
            if "BUSYGROUP" in str(e):
                logger.debug("consumer_group_exists", group=settings.consumer_group)
            else:
                raise

    async def run(self) -> None:
        """Main consumer loop.

        FLOW PER ITERATION:
        1. XREADGROUP -- block-wait for a new message
        2. Parse the task message
        3. Create an HttpExecutor and run the batch
        4. Report results back to Redis
        5. XACK the message (confirms processing is done)
        6. Loop

        WHY BLOCK-READ INSTEAD OF POLLING?
        ───────────────────────────────────
        XREADGROUP with BLOCK means the connection sleeps until a
        message arrives. This is:
        - Efficient: no busy-wait loop burning CPU
        - Low-latency: message delivered instantly when available
        - Resource-friendly: blocked connection uses ~0 CPU

        The timeout (poll_timeout_ms) ensures we periodically wake up
        to check the shutdown flag. Without it, a blocked read would
        prevent graceful shutdown.
        """
        self._running = True
        logger.info(
            "consumer_started",
            consumer=settings.consumer_name,
            stream=settings.task_stream,
            group=settings.consumer_group,
        )

        while self._running:
            try:
                WORKER_IDLE.set(1)

                # XREADGROUP: read one message, block for up to poll_timeout_ms
                # The '>' ID means "give me new messages never delivered to this consumer"
                messages = await self._redis.xreadgroup(
                    groupname=settings.consumer_group,
                    consumername=settings.consumer_name,
                    streams={settings.task_stream: ">"},
                    count=settings.batch_read_count,
                    block=settings.poll_timeout_ms,
                )

                if not messages:
                    # Timeout -- no messages available. Loop back and check shutdown.
                    continue

                WORKER_IDLE.set(0)
                self._processing_batch.set()

                # messages format: [[stream_name, [(msg_id, {field: value}), ...]]]
                for stream_name, stream_messages in messages:
                    for msg_id, msg_data in stream_messages:
                        await self._process_message(msg_id, msg_data)

                self._processing_batch.clear()

            except aioredis.ConnectionError:
                logger.error("redis_connection_lost", retry_in_seconds=5)
                await asyncio.sleep(5)

            except asyncio.CancelledError:
                logger.info("consumer_cancelled")
                break

            except Exception as e:
                logger.exception("consumer_error", error=str(e))
                await asyncio.sleep(1)  # Back off on unexpected errors

        logger.info("consumer_stopped", consumer=settings.consumer_name)

    async def _process_message(self, msg_id: str, msg_data: dict) -> None:
        """Process a single task message.

        STEPS:
        1. Parse the message fields
        2. Create an HttpExecutor
        3. Run the batch (this is the long-running part)
        4. Publish results to the result stream
        5. ACK the message

        ACK TIMING:
        ──────────
        We ACK AFTER processing, not before. This ensures that if we
        crash mid-batch, the message stays in PEL and can be reclaimed.

        Trade-off: If we crash after processing but before ACK, the
        message gets re-processed (at-least-once delivery). For load
        testing this is acceptable -- the target sees slightly more
        requests than configured, which is fine.
        """
        start_time = time.time()

        test_id = msg_data.get("test_id", "unknown")
        target_url = msg_data.get("target_url", "")
        method = msg_data.get("method", "GET")
        batch_size = int(msg_data.get("batch_size", "0"))
        concurrency = int(msg_data.get("concurrency", "50"))
        headers = json.loads(msg_data.get("headers", "{}"))
        body = msg_data.get("body", "") or None
        timeout = float(msg_data.get("timeout", "10.0"))
        batch_index = int(msg_data.get("batch_index", "0"))
        total_batches = int(msg_data.get("total_batches", "1"))

        logger.info(
            "batch_started",
            test_id=test_id,
            batch=f"{batch_index + 1}/{total_batches}",
            requests=batch_size,
            concurrency=concurrency,
            target=target_url,
        )

        if batch_size == 0:
            logger.warning("empty_batch", test_id=test_id, msg_id=msg_id)
            await self._redis.xack(settings.task_stream, settings.consumer_group, msg_id)
            return

        # Clamp concurrency to configured max
        concurrency = min(concurrency, settings.max_concurrency)

        # Create and run the executor
        executor = HttpExecutor(
            target_url=target_url,
            method=method,
            headers=headers,
            body=body,
            timeout_seconds=timeout,
            concurrency=concurrency,
        )
        self._current_executor = executor

        batch_result = await executor.execute(
            total_requests=batch_size,
            test_id=test_id,
        )

        self._current_executor = None

        # Publish results to the result stream for the orchestrator to aggregate
        await self._publish_result(batch_result, batch_index, total_batches)

        # ACK the message -- this removes it from the Pending Entry List
        await self._redis.xack(settings.task_stream, settings.consumer_group, msg_id)

        # Record metrics
        processing_time = time.time() - start_time
        BATCH_PROCESSING_DURATION.observe(processing_time)
        BATCHES_PROCESSED.inc()

        logger.info(
            "batch_acked",
            test_id=test_id,
            msg_id=msg_id,
            processing_seconds=round(processing_time, 2),
        )

    async def _publish_result(
        self,
        result: BatchResult,
        batch_index: int,
        total_batches: int,
    ) -> None:
        """Publish batch results to the result stream.

        The orchestrator (or a dedicated aggregator) reads from this
        stream to compile final test results.
        """
        avg_ms = (
            (sum(result.latencies) / len(result.latencies)) * 1000
            if result.latencies
            else 0.0
        )
        result_data = {
            "test_id": result.test_id,
            "batch_index": str(batch_index),
            "total_batches": str(total_batches),
            "total_requests": str(result.total_requests),
            "successful": str(result.successful),
            "failed": str(result.failed),
            "total_bytes": str(result.total_bytes),
            "rps": str(round(result.requests_per_second, 2)),
            "avg_ms": str(round(avg_ms, 2)),
            "p50_ms": str(round(result.percentile(50) * 1000, 2)),
            "p95_ms": str(round(result.percentile(95) * 1000, 2)),
            "p99_ms": str(round(result.percentile(99) * 1000, 2)),
            "errors": json.dumps(result.errors),
            "started_at": str(result.started_at),
            "completed_at": str(result.completed_at),
            "worker": settings.consumer_name,
        }

        await self._redis.xadd(settings.result_stream, result_data)
        logger.debug(
            "result_published",
            test_id=result.test_id,
            batch_index=batch_index,
        )

    async def shutdown(self) -> None:
        """Graceful shutdown -- stop reading, drain current batch.

        GRACEFUL SHUTDOWN SEQUENCE:
        1. Set _running = False (stops the main loop from reading new messages)
        2. If an executor is running, signal it to stop new requests
        3. Wait for the current batch to finish (in-flight requests complete)
        4. The main loop exits naturally

        WHY NOT JUST asyncio.CancelledError?
        ─────────────────────────────────────
        CancelledError would kill in-flight requests immediately, leaving
        them without ACK. Our approach lets in-flight requests complete
        and ACK their messages, preventing duplicate work.
        """
        logger.info("shutdown_requested", consumer=settings.consumer_name)
        self._running = False

        # Signal current executor to stop accepting new requests
        if self._current_executor:
            self._current_executor.request_shutdown()

        # Wait for current batch to finish (if processing)
        if self._processing_batch.is_set():
            logger.info("draining_current_batch")
            # Wait up to 25 seconds (K8s default terminationGracePeriod is 30s)
            try:
                await asyncio.wait_for(
                    self._wait_for_batch_completion(),
                    timeout=25.0,
                )
                logger.info("batch_drained_successfully")
            except asyncio.TimeoutError:
                logger.warning("batch_drain_timeout", message="Batch did not complete within 25s")

    async def _wait_for_batch_completion(self) -> None:
        """Wait until the current batch processing is complete."""
        while self._processing_batch.is_set():
            await asyncio.sleep(0.1)
