"""
PostgreSQL repository layer — all database operations go through here.

WHY A REPOSITORY PATTERN?
─────────────────────────
The repository pattern creates a clean boundary between business logic and
data access. Benefits:
1. Business logic never writes raw SQL — it calls `store.create_test()`
2. Easy to swap PostgreSQL for another DB (or a mock in tests)
3. All queries are in one place — easy to audit, optimize, add indexes
4. Transaction management is centralized

ASYNC CONTEXT MANAGERS
──────────────────────
We use `async with session.begin()` which auto-commits on success and
auto-rolls-back on exception. This prevents partial writes — a test config
is either fully created or not at all (ACID atomicity).
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Optional

import structlog
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.orchestrator.models.database import TestConfig, TestResult
from src.orchestrator.models.schemas import TestConfigCreate, TestStatus

logger = structlog.get_logger()


class TestStore:
    """Repository for test configurations and results.

    Each method is a single, focused database operation.
    Complex workflows (e.g., "create test + publish to broker") belong
    in the service layer, NOT here.
    """

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]):
        self._session_factory = session_factory

    async def create_test(self, config: TestConfigCreate) -> TestConfig:
        """Persist a new test configuration.

        Returns the created TestConfig with its generated UUID and timestamps.
        The test starts in PENDING status — it won't run until the orchestrator
        publishes tasks to the broker.
        """
        async with self._session_factory() as session:
            async with session.begin():
                db_test = TestConfig(
                    name=config.name,
                    target_url=str(config.target_url),
                    method=config.method.value,
                    total_requests=config.total_requests,
                    concurrency=config.concurrency,
                    duration_seconds=config.duration_seconds,
                    headers=config.headers,
                    body=config.body,
                    timeout_seconds=config.timeout_seconds,
                    status=TestStatus.PENDING.value,
                )
                session.add(db_test)
                await session.flush()  # Populate id + timestamps
                await session.refresh(db_test)
                logger.info(
                    "test_created",
                    test_id=str(db_test.id),
                    name=db_test.name,
                    target=db_test.target_url,
                )
                return db_test

    async def get_test(self, test_id: uuid.UUID) -> Optional[TestConfig]:
        """Fetch a single test by ID. Returns None if not found."""
        async with self._session_factory() as session:
            result = await session.execute(
                select(TestConfig).where(TestConfig.id == test_id)
            )
            return result.scalar_one_or_none()

    async def list_tests(
        self,
        status: Optional[TestStatus] = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[TestConfig]:
        """List tests with optional status filter and pagination.

        WHY PAGINATION?
        ───────────────
        Without limit/offset, a list endpoint returns ALL rows.
        With 10,000 historical tests, that's a massive response that:
        - Blows up memory on the API server
        - Takes forever for the client to parse
        - Could be used as a DoS vector

        Default limit of 50 is a sensible starting point.
        """
        async with self._session_factory() as session:
            query = select(TestConfig).order_by(TestConfig.created_at.desc())
            if status:
                query = query.where(TestConfig.status == status.value)
            query = query.limit(limit).offset(offset)
            result = await session.execute(query)
            return list(result.scalars().all())

    async def update_test_status(
        self,
        test_id: uuid.UUID,
        status: TestStatus,
    ) -> Optional[TestConfig]:
        """Update a test's status. Returns the updated test or None."""
        async with self._session_factory() as session:
            async with session.begin():
                result = await session.execute(
                    update(TestConfig)
                    .where(TestConfig.id == test_id)
                    .values(
                        status=status.value,
                        updated_at=datetime.now(timezone.utc),
                    )
                    .returning(TestConfig)
                )
                updated = result.scalar_one_or_none()
                if updated:
                    logger.info(
                        "test_status_updated",
                        test_id=str(test_id),
                        new_status=status.value,
                    )
                return updated

    async def save_result(self, result: TestResult) -> TestResult:
        """Persist aggregated test results idempotently.

        If a result row already exists for `result.test_id`, return it instead
        of raising an integrity error on the unique constraint.
        """
        existing = await self.get_result(result.test_id)
        if existing is not None:
            return existing

        async with self._session_factory() as session:
            async with session.begin():
                session.add(result)
                await session.flush()
                await session.refresh(result)
                return result

    async def get_stats(self) -> dict[str, int]:
        """Return counts of tests grouped by lifecycle status."""
        counts = {
            "total": 0,
            "pending": 0,
            "running": 0,
            "completed": 0,
            "failed": 0,
            "cancelled": 0,
        }
        async with self._session_factory() as session:
            result = await session.execute(
                select(TestConfig.status, func.count()).group_by(TestConfig.status)
            )
            for status_value, count in result.all():
                key = str(status_value).lower()
                if key in counts:
                    counts[key] = int(count)
                counts["total"] += int(count)
        return counts

    async def get_result(self, test_id: uuid.UUID) -> Optional[TestResult]:
        """Fetch results for a specific test."""
        async with self._session_factory() as session:
            result = await session.execute(
                select(TestResult).where(TestResult.test_id == test_id)
            )
            return result.scalar_one_or_none()
