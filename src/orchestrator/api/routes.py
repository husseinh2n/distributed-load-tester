"""
API route handlers for the orchestrator.

DESIGN: Thin Handlers
─────────────────────
Each handler does three things:
1. Validate input (Pydantic does this automatically via type hints)
2. Call the appropriate service
3. Return the response

Business logic lives in the service/store layers, NOT here.
This keeps handlers testable and swappable.

DEPENDENCY INJECTION (FastAPI's Depends)
────────────────────────────────────────
FastAPI's `Depends()` system is essentially dependency injection.
Instead of importing globals, handlers declare what they need as parameters.
This means:
- Tests can inject mocks without monkeypatching
- Services are created once and shared (via app.state)
- Clear dependency graph — you can see what each handler needs
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Optional

import structlog
from fastapi import APIRouter, Depends, HTTPException, Query, Request

from src.orchestrator.api.auth import get_key_identifier, require_api_key
from src.orchestrator.config import settings
from src.orchestrator.metrics import TESTS_CREATED_TOTAL, TESTS_ACTIVE, TASKS_PUBLISHED_TOTAL
from src.orchestrator.models.schemas import (
    HealthResponse,
    OverviewStatsResponse,
    ReadinessResponse,
    TestConfigCreate,
    TestConfigResponse,
    TestResultSummary,
    TestStatus,
)
from src.orchestrator.services.broker import TaskBroker
from src.orchestrator.services.store import TestStore

logger = structlog.get_logger()

router = APIRouter()


# ─── Dependency Helpers ───────────────────────────────────────────────────────


def get_store(request: Request) -> TestStore:
    """Extract the TestStore from app state.

    WHY APP.STATE?
    ─────────────
    FastAPI's app.state is the idiomatic place to store shared resources
    (DB connections, Redis clients, etc.) that are initialized once at
    startup and shared across all requests.
    """
    return request.app.state.store


def get_broker(request: Request) -> TaskBroker:
    """Extract the TaskBroker from app state."""
    return request.app.state.broker


# ─── Health Endpoints ─────────────────────────────────────────────────────────


@router.get(
    "/healthz",
    response_model=HealthResponse,
    tags=["health"],
    summary="Liveness probe",
)
async def health_check():
    """Liveness probe — is the process alive?

    K8s calls this endpoint periodically. If it fails, the pod gets restarted.
    This should NEVER depend on external services (DB, Redis).

    WHY /healthz?
    ─────────────
    Convention from Google/Kubernetes. The 'z' suffix is a Borgism
    (Google's internal cluster manager that K8s descended from).
    /healthz = liveness, /readyz = readiness.
    """
    return HealthResponse(
        status="ok",
        version=settings.app_version,
        timestamp=datetime.now(timezone.utc),
    )


@router.get(
    "/readyz",
    response_model=ReadinessResponse,
    tags=["health"],
    summary="Readiness probe",
)
async def readiness_check(request: Request):
    """Readiness probe — can this pod serve traffic?

    Checks all dependencies. If any dependency is down, the pod is marked
    as not ready and K8s stops routing traffic to it.
    """
    checks = {}

    # Check database
    try:
        store: TestStore = request.app.state.store
        # Simple query to verify DB connectivity
        await store.list_tests(limit=1)
        checks["database"] = True
    except Exception as e:
        logger.warning("readiness_check_failed", dependency="database", error=str(e))
        checks["database"] = False

    # Check Redis
    try:
        redis_client = request.app.state.redis
        await redis_client.ping()
        checks["redis"] = True
    except Exception as e:
        logger.warning("readiness_check_failed", dependency="redis", error=str(e))
        checks["redis"] = False

    all_healthy = all(checks.values())
    return ReadinessResponse(
        status="ok" if all_healthy else "degraded",
        checks=checks,
    )


# ─── Overview Stats Endpoint ─────────────────────────────────────────────────


@router.get(
    "/api/v1/stats",
    response_model=OverviewStatsResponse,
    tags=["stats"],
    summary="Get dashboard overview statistics",
)
async def get_stats(
    store: TestStore = Depends(get_store),
    broker: TaskBroker = Depends(get_broker),
    api_key: str = Depends(require_api_key),
):
    """Return aggregate test lifecycle counts and current Redis queue depth."""
    counts = await store.get_stats()
    queue_depth = await broker.get_queue_depth()
    return OverviewStatsResponse(
        total_tests=counts["total"],
        pending_tests=counts["pending"],
        running_tests=counts["running"],
        completed_tests=counts["completed"],
        failed_tests=counts["failed"],
        cancelled_tests=counts["cancelled"],
        queue_depth=queue_depth,
    )


# ─── Test Management Endpoints ────────────────────────────────────────────────


@router.post(
    "/api/v1/tests",
    response_model=TestConfigResponse,
    status_code=201,
    tags=["tests"],
    summary="Create a new load test",
)
async def create_test(
    request: Request,
    config: TestConfigCreate,
    store: TestStore = Depends(get_store),
    broker: TaskBroker = Depends(get_broker),
    api_key: str = Depends(require_api_key),
):
    """Create a new load test and publish tasks to the worker queue.

    FLOW:
    1. Validate input (Pydantic — already done by FastAPI)
    2. Persist test config to PostgreSQL (status: PENDING)
    3. Publish task batches to Redis Streams
    4. Update status to RUNNING
    5. Return the created test

    WHY NOT ASYNC TASK QUEUE?
    ─────────────────────────
    We publish to Redis synchronously in this request because:
    - Publishing 5-10 messages takes <10ms — not worth adding a background task
    - The client wants confirmation that the test was queued
    - If publishing fails, we can return an error immediately
    """
    # 1. Store the test config
    db_test = await store.create_test(config)
    TESTS_CREATED_TOTAL.inc()

    # Audit log — who created this test, from where
    logger.info(
        "audit_test_created",
        test_id=str(db_test.id),
        test_name=config.name,
        target_url=str(config.target_url),
        client_ip=request.client.host if request.client else "unknown",
        api_key_id=get_key_identifier(api_key),
    )

    # 2. Publish task batches to the broker
    try:
        message_ids = await broker.publish_tasks(
            test_id=str(db_test.id),
            target_url=str(config.target_url),
            method=config.method.value,
            total_requests=config.total_requests,
            concurrency=config.concurrency,
            headers=config.headers,
            body=config.body,
            timeout=config.timeout_seconds,
        )
        TASKS_PUBLISHED_TOTAL.inc(len(message_ids))

        # 3. Mark as RUNNING
        db_test = await store.update_test_status(db_test.id, TestStatus.RUNNING)
        TESTS_ACTIVE.inc()

    except Exception as e:
        # If broker publish fails, mark test as FAILED
        logger.error("task_publish_failed", test_id=str(db_test.id), error=str(e))
        await store.update_test_status(db_test.id, TestStatus.FAILED)
        raise HTTPException(
            status_code=503,
            detail=f"Failed to publish tasks to broker: {str(e)}",
        )

    return TestConfigResponse.model_validate(db_test)


@router.get(
    "/api/v1/tests",
    response_model=list[TestConfigResponse],
    tags=["tests"],
    summary="List all load tests",
)
async def list_tests(
    status: Optional[TestStatus] = Query(default=None, description="Filter by status"),
    limit: int = Query(default=50, ge=1, le=200, description="Max results to return"),
    offset: int = Query(default=0, ge=0, description="Pagination offset"),
    store: TestStore = Depends(get_store),
    api_key: str = Depends(require_api_key),
):
    """List all load tests with optional filtering and pagination."""
    tests = await store.list_tests(status=status, limit=limit, offset=offset)
    return [TestConfigResponse.model_validate(t) for t in tests]


@router.get(
    "/api/v1/tests/{test_id}",
    response_model=TestConfigResponse,
    tags=["tests"],
    summary="Get a specific load test",
)
async def get_test(
    test_id: uuid.UUID,
    store: TestStore = Depends(get_store),
    api_key: str = Depends(require_api_key),
):
    """Fetch a specific test by ID."""
    test = await store.get_test(test_id)
    if not test:
        raise HTTPException(status_code=404, detail="Test not found")
    return TestConfigResponse.model_validate(test)


@router.post(
    "/api/v1/tests/{test_id}/cancel",
    response_model=TestConfigResponse,
    tags=["tests"],
    summary="Cancel a running load test",
)
async def cancel_test(
    request: Request,
    test_id: uuid.UUID,
    store: TestStore = Depends(get_store),
    api_key: str = Depends(require_api_key),
):
    """Cancel a running or pending test.

    NOTE: This updates the DB status, but workers that have already
    pulled tasks will complete their current batch. True cancellation
    requires workers to poll for cancellation status — implemented in Phase 2.
    """
    test = await store.get_test(test_id)
    if not test:
        raise HTTPException(status_code=404, detail="Test not found")

    if test.status not in (TestStatus.PENDING.value, TestStatus.RUNNING.value):
        raise HTTPException(
            status_code=409,
            detail=f"Cannot cancel test in '{test.status}' status",
        )

    updated = await store.update_test_status(test_id, TestStatus.CANCELLED)
    if test.status == TestStatus.RUNNING.value:
        TESTS_ACTIVE.dec()

    # Audit log — who cancelled this test
    logger.info(
        "audit_test_cancelled",
        test_id=str(test_id),
        client_ip=request.client.host if request.client else "unknown",
        api_key_id=get_key_identifier(api_key),
    )

    return TestConfigResponse.model_validate(updated)


@router.get(
    "/api/v1/tests/{test_id}/results",
    response_model=TestResultSummary,
    tags=["results"],
    summary="Get results for a completed test",
)
async def get_test_results(
    test_id: uuid.UUID,
    store: TestStore = Depends(get_store),
    api_key: str = Depends(require_api_key),
):
    """Fetch aggregated results for a completed test."""
    result = await store.get_result(test_id)
    if not result:
        raise HTTPException(
            status_code=404,
            detail="No results found for this test. It may still be running.",
        )
    return TestResultSummary.model_validate(result)
