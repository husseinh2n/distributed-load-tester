"""
Unit tests for API key authentication and Redis-backed rate limiting middleware.
"""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import Depends, FastAPI, HTTPException, Request
from httpx import ASGITransport, AsyncClient

from src.orchestrator.api.auth import require_api_key
from src.orchestrator.api.rate_limiter import RateLimitMiddleware
from src.orchestrator.config import settings


def _make_dummy_request(path: str = "/api/v1/tests", client_ip: str = "127.0.0.1"):
    req = MagicMock(spec=Request)
    req.url = MagicMock()
    req.url.path = path
    req.client = MagicMock()
    req.client.host = client_ip
    return req


@pytest.mark.asyncio
async def test_require_api_key_disabled():
    req = _make_dummy_request()
    with patch.object(settings, "auth_enabled", False):
        result = await require_api_key(req, api_key=None)
    assert result == "auth-disabled"


@pytest.mark.asyncio
async def test_require_api_key_missing_returns_401():
    req = _make_dummy_request()
    with patch.object(settings, "auth_enabled", True), patch.object(
        settings, "api_keys", "secret-one,secret-two"
    ):
        with pytest.raises(HTTPException) as exc_info:
            await require_api_key(req, api_key=None)
    assert exc_info.value.status_code == 401


@pytest.mark.asyncio
async def test_require_api_key_invalid_returns_401():
    req = _make_dummy_request()
    with patch.object(settings, "auth_enabled", True), patch.object(
        settings, "api_keys", "secret-one,secret-two"
    ):
        with pytest.raises(HTTPException) as exc_info:
            await require_api_key(req, api_key="wrong-key")
    assert exc_info.value.status_code == 401


@pytest.mark.asyncio
async def test_require_api_key_valid_succeeds():
    req = _make_dummy_request()
    with patch.object(settings, "auth_enabled", True), patch.object(
        settings, "api_keys", "secret-one, secret-two"
    ):
        result = await require_api_key(req, api_key="secret-two")
    assert result == "secret-two"


@pytest.mark.asyncio
async def test_rate_limit_middleware_returns_429_json_response():
    """Exceeding rate limit must return HTTP 429 JSONResponse (not 500)."""
    app = FastAPI()
    app.add_middleware(RateLimitMiddleware)

    mock_pipe = MagicMock()
    mock_pipe.incr = MagicMock()
    mock_pipe.expire = MagicMock()
    mock_pipe.execute = AsyncMock(return_value=[61, True])

    mock_redis = MagicMock()
    mock_redis.pipeline = MagicMock(return_value=mock_pipe)
    app.state.redis = mock_redis

    @app.get("/api/v1/ping")
    async def ping():
        return {"ok": True}

    @app.get("/healthz")
    async def healthz():
        return {"status": "ok"}

    transport = ASGITransport(app=app)
    with patch.object(settings, "rate_limit_enabled", True), patch.object(
        settings, "rate_limit_requests_per_minute", 60
    ):
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            limited = await client.get("/api/v1/ping")
            assert limited.status_code == 429
            assert limited.headers["X-RateLimit-Remaining"] == "0"
            assert limited.headers["X-RateLimit-Limit"] == "60"
            assert "Rate limit exceeded" in limited.json()["detail"]

            # Exempt path bypasses rate limiting
            health = await client.get("/healthz")
            assert health.status_code == 200
            assert health.json() == {"status": "ok"}
