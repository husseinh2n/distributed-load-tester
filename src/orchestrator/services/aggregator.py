"""
Results aggregator — consumes worker batch results from Redis Streams,
combines them once all batches finish, and persists the final TestResult
in PostgreSQL.

WHY BUFFER BATCHES IN REDIS?
────────────────────────────
Multiple orchestrator replicas can run in Kubernetes. Storing partial batch
results in a Redis Hash keyed by `test_id` ensures:
1. Any replica can finish aggregating regardless of which replica received
   earlier batches.
2. Partial progress survives orchestrator pod restarts.
3. A Redis SET NX lock prevents two replicas from finalizing the same test.
"""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from datetime import datetime, timezone
from typing import Any

import redis.asyncio as aioredis
import structlog

from src.orchestrator.metrics import TESTS_ACTIVE
from src.orchestrator.models.database import TestResult
from src.orchestrator.models.schemas import TestStatus
from src.orchestrator.services.store import TestStore

logger = structlog.get_logger()

RESULT_STREAM = "loadforge:results"
AGGREGATOR_GROUP = "aggregators"
BATCH_HASH_PREFIX = "loadforge:test_batches:"
FINALIZE_LOCK_PREFIX = "loadforge:test_finalized:"
BATCH_TTL_SECONDS = 86400  # 24 hours
FINALIZE_LOCK_TTL_SECONDS = 3600  # 1 hour


class ResultsAggregator:
    """Consumes batch summaries from Redis Streams and finalizes test results."""

    def __init__(
        self,
        redis_client: aioredis.Redis,
        store: TestStore,
        consumer_name: str | None = None,
    ):
        self._redis = redis_client
        self._store = store
        self._consumer_name = consumer_name or os.environ.get(
            "HOSTNAME", f"orchestrator-{uuid.uuid4().hex[:8]}"
        )
        self._running = False

    async def ensure_consumer_group(self) -> None:
        """Create the aggregator consumer group idempotently."""
        try:
            await self._redis.xgroup_create(
                name=RESULT_STREAM,
                groupname=AGGREGATOR_GROUP,
                id="0",
                mkstream=True,
            )
            logger.info("aggregator_group_created", group=AGGREGATOR_GROUP)
        except aioredis.ResponseError as e:
            if "BUSYGROUP" in str(e):
                logger.debug("aggregator_group_exists", group=AGGREGATOR_GROUP)
            else:
                raise

    async def run(self) -> None:
        """Main background loop consuming from loadforge:results."""
        self._running = True
        logger.info(
            "aggregator_started",
            consumer=self._consumer_name,
            stream=RESULT_STREAM,
            group=AGGREGATOR_GROUP,
        )

        while self._running:
            try:
                messages = await self._redis.xreadgroup(
                    groupname=AGGREGATOR_GROUP,
                    consumername=self._consumer_name,
                    streams={RESULT_STREAM: ">"},
                    count=10,
                    block=2000,
                )
                if not messages:
                    continue

                for _stream_name, stream_messages in messages:
                    for msg_id, msg_data in stream_messages:
                        await self.process_result_message(msg_id, msg_data)

            except asyncio.CancelledError:
                logger.info("aggregator_cancelled")
                break
            except Exception as e:
                logger.error("aggregator_loop_error", error=str(e))
                await asyncio.sleep(1)

        logger.info("aggregator_stopped", consumer=self._consumer_name)

    def stop(self) -> None:
        """Signal the aggregator loop to stop after the current iteration."""
        self._running = False

    async def process_result_message(self, msg_id: str, msg_data: dict[str, Any]) -> None:
        """Store a single batch result and finalize the test when all batches arrive."""
        test_id = msg_data.get("test_id")
        if not test_id:
            logger.warning("aggregator_missing_test_id", msg_id=msg_id)
            await self._redis.xack(RESULT_STREAM, AGGREGATOR_GROUP, msg_id)
            return

        batch_index = str(msg_data.get("batch_index", "0"))
        total_batches = max(1, int(msg_data.get("total_batches", "1")))
        batch_key = f"{BATCH_HASH_PREFIX}{test_id}"

        await self._redis.hset(batch_key, batch_index, json.dumps(msg_data))
        await self._redis.expire(batch_key, BATCH_TTL_SECONDS)
        await self._redis.xack(RESULT_STREAM, AGGREGATOR_GROUP, msg_id)

        received_count = await self._redis.hlen(batch_key)
        logger.debug(
            "aggregator_batch_received",
            test_id=test_id,
            batch_index=batch_index,
            received=received_count,
            total_batches=total_batches,
        )

        if received_count >= total_batches:
            lock_key = f"{FINALIZE_LOCK_PREFIX}{test_id}"
            acquired = await self._redis.set(
                lock_key, "1", nx=True, ex=FINALIZE_LOCK_TTL_SECONDS
            )
            if not acquired:
                logger.debug("aggregator_already_finalized", test_id=test_id)
                return

            raw_batches = await self._redis.hgetall(batch_key)
            batches = [json.loads(val) for val in raw_batches.values()]
            await self._finalize_test(test_id, batches)
            await self._redis.delete(batch_key)

    @staticmethod
    def _aggregate_batches(test_id: uuid.UUID, batches: list[dict[str, Any]]) -> TestResult:
        """Combine multiple worker batch dictionaries into a single TestResult.

        Aggregation strategy:
        - Totals (requests, successes, failures, bytes): exact sum.
        - Error distribution: sum counts per error type across batches.
        - Overall RPS: total_requests / (max completed_at - min started_at)
          when duration > 0, otherwise sum of per-batch RPS.
        - avg_latency_ms, p50_latency_ms, p95_latency_ms: request-weighted
          average across batches (falls back to p50_ms if avg_ms is absent).
        - p99_latency_ms: maximum across batches (conservative upper bound so
          tail latency spikes on any single worker pod are never masked).
        """
        total_requests = 0
        successful = 0
        failed = 0
        total_bytes = 0
        error_distribution: dict[str, int] = {}

        weighted_avg = 0.0
        weighted_p50 = 0.0
        weighted_p95 = 0.0
        max_p99 = 0.0
        sum_rps = 0.0

        start_times: list[float] = []
        end_times: list[float] = []

        for batch in batches:
            reqs = int(batch.get("total_requests", 0))
            total_requests += reqs
            successful += int(batch.get("successful", 0))
            failed += int(batch.get("failed", 0))
            total_bytes += int(batch.get("total_bytes", 0))

            raw_errors = batch.get("errors", "{}")
            parsed_errors = (
                json.loads(raw_errors) if isinstance(raw_errors, str) else (raw_errors or {})
            )
            for err_type, count in parsed_errors.items():
                error_distribution[err_type] = error_distribution.get(err_type, 0) + int(count)

            p50_ms = float(batch.get("p50_ms", 0.0))
            avg_ms = float(batch.get("avg_ms", p50_ms))
            p95_ms = float(batch.get("p95_ms", 0.0))
            p99_ms = float(batch.get("p99_ms", 0.0))

            weighted_avg += avg_ms * reqs
            weighted_p50 += p50_ms * reqs
            weighted_p95 += p95_ms * reqs
            max_p99 = max(max_p99, p99_ms)
            sum_rps += float(batch.get("rps", 0.0))

            started = float(batch.get("started_at", 0.0))
            completed = float(batch.get("completed_at", 0.0))
            if started > 0:
                start_times.append(started)
            if completed > 0:
                end_times.append(completed)

        if total_requests > 0:
            avg_latency_ms = weighted_avg / total_requests
            p50_latency_ms = weighted_p50 / total_requests
            p95_latency_ms = weighted_p95 / total_requests
        else:
            avg_latency_ms = 0.0
            p50_latency_ms = 0.0
            p95_latency_ms = 0.0

        min_start = min(start_times) if start_times else 0.0
        max_end = max(end_times) if end_times else 0.0
        duration = max_end - min_start if min_start > 0 and max_end > min_start else 0.0
        overall_rps = (total_requests / duration) if duration > 0 else sum_rps

        started_dt = (
            datetime.fromtimestamp(min_start, tz=timezone.utc) if min_start > 0 else None
        )
        completed_dt = (
            datetime.fromtimestamp(max_end, tz=timezone.utc) if max_end > 0 else None
        )

        return TestResult(
            test_id=test_id,
            total_requests_sent=total_requests,
            successful_requests=successful,
            failed_requests=failed,
            avg_latency_ms=round(avg_latency_ms, 2),
            p50_latency_ms=round(p50_latency_ms, 2),
            p95_latency_ms=round(p95_latency_ms, 2),
            p99_latency_ms=round(max_p99, 2),
            requests_per_second=round(overall_rps, 2),
            total_bytes_received=total_bytes,
            error_distribution=error_distribution,
            started_at=started_dt,
            completed_at=completed_dt,
        )

    async def _finalize_test(self, test_id_str: str, batches: list[dict[str, Any]]) -> None:
        """Persist aggregated results and transition test status to COMPLETED."""
        try:
            test_uuid = uuid.UUID(test_id_str)
        except ValueError:
            logger.error("aggregator_invalid_test_id", test_id=test_id_str)
            return

        test_result = self._aggregate_batches(test_uuid, batches)
        await self._store.save_result(test_result)

        test = await self._store.get_test(test_uuid)
        if test and test.status not in (
            TestStatus.CANCELLED.value,
            TestStatus.COMPLETED.value,
        ):
            previous_status = test.status
            await self._store.update_test_status(test_uuid, TestStatus.COMPLETED)
            if previous_status == TestStatus.RUNNING.value and TESTS_ACTIVE._value.get() > 0:
                TESTS_ACTIVE.dec()

        logger.info(
            "test_results_aggregated",
            test_id=test_id_str,
            batches=len(batches),
            total_requests=test_result.total_requests_sent,
            successful=test_result.successful_requests,
            failed=test_result.failed_requests,
            rps=test_result.requests_per_second,
            p99_ms=test_result.p99_latency_ms,
        )
