"""
SQLAlchemy ORM models — the persistence layer.

WHY SQLALCHEMY + ASYNC?
───────────────────────
We use SQLAlchemy 2.0's async engine with asyncpg (the fastest PostgreSQL
driver for Python). This matters because the orchestrator is an I/O-bound
service: it's mostly waiting on DB queries and Redis operations.

With sync SQLAlchemy, each DB query blocks the entire thread — meaning we'd
need a thread pool to handle concurrent requests. With async, a single event
loop can handle hundreds of concurrent requests because it switches to other
work while waiting for I/O.

TRADE-OFF: ORM vs Raw SQL
─────────────────────────
| Approach      | Pros                                    | Cons                              |
|───────────────|─────────────────────────────────────────|───────────────────────────────────|
| ORM (chosen)  | Type safety, migrations, relationships  | Slight overhead, N+1 risk        |
| Raw SQL       | Full control, no abstraction leak        | Manual mapping, migration DIY     |
| Query builder | Middle ground (e.g., SQLAlchemy Core)   | Less Pythonic than ORM            |

We chose ORM for developer productivity + Alembic migration support.
For hot paths (metrics aggregation), we can drop to raw SQL.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

from sqlalchemy import DateTime, Enum, Integer, String, Text, Float, func
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.ext.asyncio import AsyncAttrs, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


# ─── Base ─────────────────────────────────────────────────────────────────────


class Base(AsyncAttrs, DeclarativeBase):
    """Base class for all ORM models.

    AsyncAttrs mixin enables lazy-loading to work with async sessions.
    Without it, accessing a relationship on an async model raises
    MissingGreenlet errors.
    """

    pass


# ─── Models ───────────────────────────────────────────────────────────────────


class TestConfig(Base):
    """A load test configuration + its lifecycle status.

    Each row represents a single test run. The `status` column tracks
    the test through its lifecycle (PENDING → RUNNING → COMPLETED/FAILED).

    DESIGN: UUID Primary Keys
    ─────────────────────────
    We use UUIDs instead of auto-incrementing integers because:
    1. They're globally unique — safe for distributed systems
    2. No sequential ID enumeration attacks (attacker can't guess IDs)
    3. Can be generated client-side (useful for idempotent creates)
    4. No DB round-trip needed to get the ID before insert

    TRADE-OFF: UUIDs are larger (16 bytes vs 4 bytes) and slower to index
    than integers. At our scale (<millions of tests), this is irrelevant.
    """

    __tablename__ = "test_configs"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    target_url: Mapped[str] = mapped_column(String(2048), nullable=False)
    method: Mapped[str] = mapped_column(String(10), nullable=False, default="GET")
    total_requests: Mapped[int] = mapped_column(Integer, nullable=False, default=1000)
    concurrency: Mapped[int] = mapped_column(Integer, nullable=False, default=50)
    duration_seconds: Mapped[int | None] = mapped_column(Integer, nullable=True)
    headers: Mapped[dict | None] = mapped_column(JSONB, nullable=True)
    body: Mapped[str | None] = mapped_column(Text, nullable=True)
    timeout_seconds: Mapped[float] = mapped_column(Float, nullable=False, default=10.0)
    status: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        default="PENDING",
        index=True,  # Frequently filtered by status
    )

    # Timestamps — always store in UTC.
    # WHY UTC? Because timezone-aware timestamps in a distributed system
    # where workers might run in different regions is a nightmare otherwise.
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )

    def __repr__(self) -> str:
        return f"<TestConfig(id={self.id}, name='{self.name}', status={self.status})>"


class TestResult(Base):
    """Aggregated results for a completed load test.

    This stores the final summary — individual request-level data lives
    in Prometheus (time-series) not in PostgreSQL (relational).

    WHY NOT STORE EVERY REQUEST IN POSTGRES?
    ─────────────────────────────────────────
    A load test with 100,000 requests would create 100,000 rows.
    That's fine for one test, but after 100 tests you have 10M rows
    of ephemeral data that's only useful for time-series analysis.
    Prometheus is purpose-built for this. PostgreSQL stores summaries.
    """

    __tablename__ = "test_results"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    test_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        nullable=False,
        index=True,
        unique=True,
    )
    total_requests_sent: Mapped[int] = mapped_column(Integer, default=0)
    successful_requests: Mapped[int] = mapped_column(Integer, default=0)
    failed_requests: Mapped[int] = mapped_column(Integer, default=0)
    avg_latency_ms: Mapped[float] = mapped_column(Float, default=0.0)
    p50_latency_ms: Mapped[float] = mapped_column(Float, default=0.0)
    p95_latency_ms: Mapped[float] = mapped_column(Float, default=0.0)
    p99_latency_ms: Mapped[float] = mapped_column(Float, default=0.0)
    requests_per_second: Mapped[float] = mapped_column(Float, default=0.0)
    total_bytes_received: Mapped[int] = mapped_column(Integer, default=0)
    error_distribution: Mapped[dict] = mapped_column(JSONB, default=dict)
    started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    def __repr__(self) -> str:
        return f"<TestResult(test_id={self.test_id}, rps={self.requests_per_second})>"


# ─── Database Engine Factory ──────────────────────────────────────────────────


def create_db_engine(database_url: str):
    """Create an async SQLAlchemy engine.

    CONNECTION POOLING NOTES:
    ─────────────────────────
    - pool_size=5: Max persistent connections. Matches typical pod concurrency.
    - max_overflow=10: Burst connections beyond pool_size. These are closed after use.
    - pool_pre_ping=True: Tests connections before use. Prevents "server closed the connection
      unexpectedly" errors after DB restarts (common in K8s when PostgreSQL pods restart).

    TRADE-OFF: pool_pre_ping adds one round-trip per connection checkout.
    This is ~1ms overhead vs risking a failed request on a stale connection.
    In production, worth it. In benchmarks, you might disable it.
    """
    engine = create_async_engine(
        database_url,
        pool_size=5,
        max_overflow=10,
        pool_pre_ping=True,
        echo=False,  # Set True for SQL debugging (NEVER in production)
    )
    return engine


def create_session_factory(engine):
    """Create an async session factory bound to the engine."""
    return async_sessionmaker(engine, expire_on_commit=False)
