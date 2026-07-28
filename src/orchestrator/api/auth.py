"""
API Key authentication for the LoadForge orchestrator.

WHY API KEY AUTH?
─────────────────
A load testing platform is inherently dangerous — it's a tool that generates
HTTP floods. Without access control, anyone who can reach the API can:
1. DDoS arbitrary targets via the worker fleet
2. Exhaust cluster resources (CPU, memory, network)
3. Create noise in monitoring systems

API keys provide a simple but effective first layer of defense:
- Identity: audit trail of who launched each test
- Access control: only authorized users can create/manage tests
- Revocation: rotate keys without code changes (update K8s Secret)

TRADE-OFF: API Keys vs OAuth2 vs mTLS
──────────────────────────────────────
We chose API keys for simplicity. In production with user-facing features,
add OAuth2/OIDC on top. For service-to-service auth, add mTLS.

IMPLEMENTATION:
───────────────
- Keys are loaded from the API_KEYS environment variable (comma-separated)
- In K8s, this comes from a Secret (k8s/secrets/api-keys-secret.yaml)
- The X-API-Key header is checked on all /api/* endpoints
- Health endpoints (/healthz, /readyz, /metrics) are UNAUTHENTICATED
  (required for K8s probes and Prometheus scraping)
"""

from __future__ import annotations

import hashlib
import hmac
from typing import Optional

import structlog
from fastapi import HTTPException, Security, Request
from fastapi.security import APIKeyHeader

from src.orchestrator.config import settings
from src.orchestrator.metrics import AUTH_FAILURES_TOTAL

logger = structlog.get_logger()

# ─── API Key Header Scheme ────────────────────────────────────────────────────
# FastAPI's APIKeyHeader integrates with OpenAPI/Swagger — the "Authorize"
# button in /docs will show an API key input field.

_api_key_header = APIKeyHeader(
    name="X-API-Key",
    auto_error=False,  # We handle the error ourselves for better logging
    description="API key for authentication. Get one from your admin.",
)


def _get_valid_keys() -> set[str]:
    """Load valid API keys from settings.

    Keys are comma-separated in the API_KEYS environment variable.
    Empty keys (from trailing commas) are filtered out.
    """
    if not settings.api_keys:
        return set()
    return {k.strip() for k in settings.api_keys.split(",") if k.strip()}


def _mask_key(key: str) -> str:
    """Mask an API key for logging — show only the first 8 characters.

    SECURITY: Never log full API keys. If logs are compromised, masked keys
    are useless to an attacker but still useful for debugging.
    """
    if len(key) <= 8:
        return key[:2] + "***"
    return key[:8] + "***"


def _constant_time_compare(a: str, b: str) -> bool:
    """Compare two strings in constant time to prevent timing attacks.

    WHY CONSTANT TIME?
    ──────────────────
    A naive string comparison (`a == b`) returns False at the first
    mismatched character. An attacker can measure response times to
    determine how many characters of their guess are correct, then
    brute-force the key one character at a time.

    hmac.compare_digest() always compares all characters, taking the
    same amount of time regardless of where the mismatch occurs.
    """
    return hmac.compare_digest(a.encode("utf-8"), b.encode("utf-8"))


async def require_api_key(
    request: Request,
    api_key: Optional[str] = Security(_api_key_header),
) -> str:
    """FastAPI dependency that enforces API key authentication.

    Usage in route handlers:
        @router.post("/api/v1/tests")
        async def create_test(api_key: str = Depends(require_api_key)):
            ...

    Returns the validated API key (for audit logging).
    Raises HTTPException 401 if the key is missing or invalid.
    """
    # If auth is disabled (local dev), skip validation
    if not settings.auth_enabled:
        return "auth-disabled"

    valid_keys = _get_valid_keys()

    if not api_key:
        logger.warning(
            "auth_failed",
            reason="missing_api_key",
            client_ip=request.client.host if request.client else "unknown",
            path=request.url.path,
        )
        AUTH_FAILURES_TOTAL.labels(reason="missing_key").inc()
        raise HTTPException(
            status_code=401,
            detail="Missing API key. Provide X-API-Key header.",
            headers={"WWW-Authenticate": "ApiKey"},
        )

    # Check against all valid keys using constant-time comparison
    key_valid = any(_constant_time_compare(api_key, vk) for vk in valid_keys)

    if not key_valid:
        logger.warning(
            "auth_failed",
            reason="invalid_api_key",
            key_prefix=_mask_key(api_key),
            client_ip=request.client.host if request.client else "unknown",
            path=request.url.path,
        )
        AUTH_FAILURES_TOTAL.labels(reason="invalid_key").inc()
        raise HTTPException(
            status_code=401,
            detail="Invalid API key.",
            headers={"WWW-Authenticate": "ApiKey"},
        )

    return api_key


def get_key_identifier(api_key: str) -> str:
    """Generate a stable, non-reversible identifier for an API key.

    Used in audit logs so we can correlate actions by key without
    logging the actual key value.

    Uses SHA-256 hash of the key, truncated to 12 hex characters.
    This is NOT for cryptographic security — it's for log correlation.
    """
    if api_key == "auth-disabled":
        return "auth-disabled"
    return hashlib.sha256(api_key.encode("utf-8")).hexdigest()[:12]
