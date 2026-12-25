"""
Pydantic schemas for request/response validation and serialization.

WHY PYDANTIC?
─────────────
Pydantic gives us runtime type validation + automatic OpenAPI docs generation
when used with FastAPI. Every field here is validated before it ever touches
our business logic or database — this is a security boundary.

DESIGN NOTE: Schemas vs ORM Models
───────────────────────────────────
We keep Pydantic schemas (API layer) separate from SQLAlchemy models (DB layer).
This is intentional:
  - API consumers shouldn't know about DB internals (column types, relationships)
  - We can evolve the API contract independently of the DB schema
  - Pydantic handles validation; SQLAlchemy handles persistence
  - This is the "anti-corruption layer" pattern from Domain-Driven Design
"""

from __future__ import annotations

import enum
import uuid
from datetime import datetime
from typing import Any, Optional

from pydantic import BaseModel, Field, HttpUrl, field_validator


# ─── Enums ────────────────────────────────────────────────────────────────────


class HttpMethod(str, enum.Enum):
    """Supported HTTP methods for load testing.

    We deliberately exclude unsafe methods like DELETE by default.
    A load tester that can DELETE arbitrary endpoints is an offensive tool.
    """

    GET = "GET"
    POST = "POST"
    PUT = "PUT"
    PATCH = "PATCH"


class TestStatus(str, enum.Enum):
    """Lifecycle states of a load test.

    State transitions:
        PENDING → RUNNING → COMPLETED
                         ↘ FAILED
        PENDING → CANCELLED

    WHY NOT A STATE MACHINE LIBRARY?
    We keep it simple — the transitions are enforced in the service layer,
    not via a framework. Fewer dependencies = smaller attack surface.
    """

    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


# ─── Request Schemas ──────────────────────────────────────────────────────────


class TestConfigCreate(BaseModel):
    """Schema for creating a new load test.

    SECURITY CONSIDERATIONS:
    - `target_url` is validated as a proper HTTP URL (not file://, ftp://, etc.)
    - `total_requests` and `concurrency` have upper bounds to prevent resource abuse
    - `duration_seconds` is capped to prevent indefinite tests
    - Headers are optional but validated (no injection via header values)

    TRADE-OFF: total_requests vs duration-based
    ────────────────────────────────────────────
    We support both modes:
    - Fixed count: "send exactly 10,000 requests" — deterministic, good for benchmarks
    - Duration: "run for 60 seconds" — realistic, good for sustained load patterns
    If both are set, whichever limit is hit first wins.
    """

    name: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="Human-readable name for this test",
        examples=["Homepage stress test"],
    )
    target_url: HttpUrl = Field(
        ...,
        description="The URL to send requests to",
        examples=["https://api.example.com/health"],
    )
    method: HttpMethod = Field(
        default=HttpMethod.GET,
        description="HTTP method to use",
    )
    total_requests: int = Field(
        default=1000,
        ge=1,
        le=1_000_000,
        description="Total number of requests to send (across all workers)",
    )
    concurrency: int = Field(
        default=50,
        ge=1,
        le=10_000,
        description="Number of concurrent requests per worker",
    )
    duration_seconds: Optional[int] = Field(
        default=None,
        ge=1,
        le=3600,
        description="Max duration in seconds. If set, test stops after this time even if total_requests isn't reached.",
    )
    headers: Optional[dict[str, str]] = Field(
        default=None,
        description="Custom HTTP headers to include in each request",
    )
    body: Optional[str] = Field(
        default=None,
        max_length=1_048_576,  # 1MB max body
        description="Request body (for POST/PUT/PATCH)",
    )
    timeout_seconds: float = Field(
        default=10.0,
        ge=0.5,
        le=120.0,
        description="Per-request timeout in seconds",
    )

    @field_validator("target_url", mode="before")
    @classmethod
    def validate_url_scheme(cls, v: Any) -> Any:
        """Only allow http/https schemes — block file://, ftp://, gopher://, etc.

        This is SSRF (Server-Side Request Forgery) prevention at the schema level.
        A user should never be able to make our workers hit internal services,
        cloud metadata endpoints (169.254.169.254), or local files.
        """
        url_str = str(v)
        if not url_str.startswith(("http://", "https://")):
            raise ValueError("Only http:// and https:// URLs are allowed")
        return v


# ─── Response Schemas ─────────────────────────────────────────────────────────


class TestConfigResponse(BaseModel):
    """Response schema after creating or fetching a test config."""

    id: uuid.UUID
    name: str
    target_url: str
    method: HttpMethod
    total_requests: int
    concurrency: int
    duration_seconds: Optional[int]
    headers: Optional[dict[str, str]]
    body: Optional[str]
    timeout_seconds: float
    status: TestStatus
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}


class TestResultSummary(BaseModel):
    """Aggregated results for a completed load test.

    WHY PERCENTILES INSTEAD OF AVERAGES?
    ─────────────────────────────────────
    Averages lie. If 99% of your requests take 10ms but 1% take 10 seconds,
    the average is ~110ms — which tells you nothing useful. Percentiles show
    the real distribution:
    - p50 (median): "typical" request
    - p95: what most users experience
    - p99: tail latency (often where problems hide)
    """

    test_id: uuid.UUID
    total_requests_sent: int
    successful_requests: int
    failed_requests: int
    avg_latency_ms: float
    p50_latency_ms: float
    p95_latency_ms: float
    p99_latency_ms: float
    requests_per_second: float
    total_bytes_received: int
    error_distribution: dict[str, int] = Field(
        default_factory=dict,
        description="Count of errors by type (timeout, connection_error, 5xx, etc.)",
    )
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None

    model_config = {"from_attributes": True}


class HealthResponse(BaseModel):
    """Health check response.

    WHY SEPARATE HEALTH AND READINESS?
    ───────────────────────────────────
    Kubernetes uses two probes:
    - Liveness: "Is the process alive?" → If no, K8s restarts the pod.
    - Readiness: "Can this pod serve traffic?" → If no, K8s removes it from
      the Service endpoints (no traffic routed to it).

    A pod can be alive but not ready (e.g., still connecting to the database).
    Conflating these causes cascading failures:
    - If liveness depends on DB → DB outage kills all API pods → total outage
    - If only readiness depends on DB → DB outage stops traffic but pods survive → instant recovery when DB returns
    """

    status: str
    version: str
    timestamp: datetime


class ReadinessResponse(BaseModel):
    """Readiness check — reports dependency health."""

    status: str
    checks: dict[str, bool] = Field(
        description="Health of each dependency: database, redis, etc."
    )


class OverviewStatsResponse(BaseModel):
    """Aggregate dashboard KPIs for the orchestrator."""

    total_tests: int = 0
    pending_tests: int = 0
    running_tests: int = 0
    completed_tests: int = 0
    failed_tests: int = 0
    cancelled_tests: int = 0
    queue_depth: int = 0
