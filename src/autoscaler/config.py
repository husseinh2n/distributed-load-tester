"""
Autoscaler configuration.
"""

from pydantic_settings import BaseSettings


class AutoscalerSettings(BaseSettings):
    """Autoscaler-specific settings loaded from environment variables."""

    # -- Prometheus --
    prometheus_url: str = "http://prometheus:9090"

    # -- Kubernetes --
    kubernetes_namespace: str = "loadforge"
    worker_deployment_name: str = "worker"

    # -- Scaling Parameters --
    min_workers: int = 2
    max_workers: int = 20
    tasks_per_worker: float = 2.0  # target tasks per worker
    scale_interval_seconds: int = 15
    scale_down_cooldown_seconds: int = 60

    # -- Debugging --
    debug: bool = True

    model_config = {
        "env_prefix": "AUTOSCALER_",
        "env_file": ".env",
        "env_file_encoding": "utf-8",
        "case_sensitive": False,
    }


settings = AutoscalerSettings()
