"""
Application configuration using Pydantic Settings.

WHY PYDANTIC SETTINGS?
──────────────────────
Environment variables are the standard way to configure containers (12-Factor App).
Pydantic Settings gives us:
1. Type validation — catch misconfig at startup, not at runtime
2. Default values — sensible defaults for local dev
3. .env file support — easy local development
4. Automatic documentation — the class IS the documentation

SECURITY: Secrets via Environment Variables
───────────────────────────────────────────
In Kubernetes, these come from Secrets or ConfigMaps mounted as env vars.
NEVER hardcode secrets. NEVER commit .env files to git.

The 12-Factor App methodology (https://12factor.net/config) says:
"Store config in the environment." This is why.
"""

from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """Application settings loaded from environment variables.

    Every field here maps to an environment variable with the same name
    (case-insensitive). Example: `database_url` ← `DATABASE_URL` env var.
    """

    # ── Application ───────────────────────────────────────────────────────
    app_name: str = "LoadForge"
    app_version: str = "0.1.0"
    debug: bool = False

    # ── Database ──────────────────────────────────────────────────────────
    # Format: postgresql+asyncpg://user:password@host:port/dbname
    # WHY asyncpg? It's 3-5x faster than psycopg2 for async workloads.
    database_url: str = "postgresql+asyncpg://loadforge:loadforge@localhost:5432/loadforge"

    # ── Redis ─────────────────────────────────────────────────────────────
    redis_url: str = "redis://localhost:6379/0"

    # ── Worker Configuration ──────────────────────────────────────────────
    # These defaults can be overridden per-test via the API
    default_concurrency: int = 50
    max_concurrency: int = 10_000
    max_total_requests: int = 1_000_000

    # ── Server ────────────────────────────────────────────────────────────
    host: str = "0.0.0.0"
    port: int = 8000

    # ── Metrics ───────────────────────────────────────────────────────────
    metrics_port: int = 9090

    # ── Authentication (Phase 5) ──────────────────────────────────────────
    # API key authentication. Disabled by default for local dev.
    # In K8s, set AUTH_ENABLED=true and provide API_KEYS via Secret.
    auth_enabled: bool = False
    api_keys: str = ""  # Comma-separated list of valid API keys

    # ── Rate Limiting (Phase 5) ───────────────────────────────────────────
    # Redis-backed rate limiting on /api/* endpoints.
    rate_limit_enabled: bool = False
    rate_limit_requests_per_minute: int = 60

    model_config = {
        "env_prefix": "",           # No prefix — DATABASE_URL, not APP_DATABASE_URL
        "env_file": ".env",         # Load from .env file for local dev
        "env_file_encoding": "utf-8",
        "case_sensitive": False,    # DATABASE_URL == database_url
    }


# Singleton pattern — settings are loaded once at import time.
# In tests, you can override this with dependency injection.
settings = Settings()
