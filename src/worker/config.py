"""
Worker configuration.

Workers share some config with the orchestrator (Redis URL, stream names)
but have their own settings (consumer name, poll interval, etc.).
"""

import os
import uuid

from pydantic_settings import BaseSettings


class WorkerSettings(BaseSettings):
    """Worker-specific settings loaded from environment variables.

    DESIGN: UNIQUE CONSUMER NAMES
    ─────────────────────────────
    Each worker in a consumer group needs a unique consumer name. In K8s,
    we use the pod name (set via the Downward API or HOSTNAME env var).

    Why unique names matter:
    - Redis tracks which messages each consumer has read
    - If two consumers share a name, ACKs get confused
    - Pending Entry List (PEL) is per-consumer -- collisions cause message loss

    If HOSTNAME isn't set (local dev), we generate a random UUID.
    """

    # -- Redis --
    redis_url: str = "redis://localhost:6379/0"

    # -- Stream config (must match orchestrator's broker.py) --
    task_stream: str = "loadforge:tasks"
    result_stream: str = "loadforge:results"
    consumer_group: str = "workers"

    # Unique consumer name -- defaults to pod name in K8s
    consumer_name: str = os.environ.get("HOSTNAME", f"worker-{uuid.uuid4().hex[:8]}")

    # -- Worker behavior --
    # How long to block waiting for new messages (milliseconds).
    # XREADGROUP BLOCK timeout. 0 = block forever, but we use a finite
    # value so the main loop can check the shutdown flag periodically.
    poll_timeout_ms: int = 5000

    # Max messages to read in one XREADGROUP call.
    # Larger = fewer Redis round-trips but more memory per read.
    batch_read_count: int = 1

    # -- HTTP execution --
    default_concurrency: int = 50
    max_concurrency: int = 10_000

    # -- Metrics server --
    metrics_host: str = "0.0.0.0"
    metrics_port: int = 9100  # Different from orchestrator's 8000

    model_config = {
        "env_prefix": "",
        "env_file": ".env",
        "env_file_encoding": "utf-8",
        "case_sensitive": False,
    }


settings = WorkerSettings()
