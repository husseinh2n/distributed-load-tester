"""
LoadForge Autoscaler — custom Kubernetes controller.
"""

import asyncio
import math
import time
from typing import Optional

import httpx
import structlog
from kubernetes import client, config

from src.autoscaler.config import settings

# Configure structured logging
structlog.configure(
    processors=[
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        structlog.processors.StackInfoRenderer(),
        structlog.dev.set_exc_info,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.dev.ConsoleRenderer() if settings.debug else structlog.processors.JSONRenderer(),
    ],
    wrapper_class=structlog.make_filtering_bound_logger(0),  # 0 = DEBUG level
    context_class=dict,
    logger_factory=structlog.PrintLoggerFactory(),
    cache_logger_on_first_use=True,
)

logger = structlog.get_logger()


class K8sScaler:
    """Interface to read and write worker deployment replica count in Kubernetes."""

    def __init__(self):
        self.mock_mode = False
        self.mock_replicas = 3  # Default fallback replicas for local development
        try:
            try:
                config.load_incluster_config()
                logger.info("k8s_auth_incluster_success")
            except config.ConfigException:
                config.load_kube_config()
                logger.info("k8s_auth_kubeconfig_success")
            self.client = client.AppsV1Api()
        except Exception as e:
            logger.warning(
                "k8s_auth_failed_using_mock_mode",
                error=str(e),
                message="Autoscaler will log scaling decisions but not apply them to K8s.",
            )
            self.mock_mode = True

    def get_replicas(self, namespace: str, deployment_name: str) -> int:
        """Get current replica count for the target deployment."""
        if self.mock_mode:
            return self.mock_replicas
        try:
            dep = self.client.read_namespaced_deployment(name=deployment_name, namespace=namespace)
            if dep.spec and dep.spec.replicas is not None:
                return dep.spec.replicas
            return 0
        except Exception as e:
            logger.error("k8s_get_replicas_failed", namespace=namespace, deployment=deployment_name, error=str(e))
            raise

    def set_replicas(self, namespace: str, deployment_name: str, replicas: int) -> None:
        """Set replica count for the target deployment."""
        if self.mock_mode:
            logger.info("k8s_set_replicas_mock", namespace=namespace, deployment=deployment_name, replicas=replicas)
            self.mock_replicas = replicas
            return
        try:
            body = {"spec": {"replicas": replicas}}
            self.client.patch_namespaced_deployment(name=deployment_name, namespace=namespace, body=body)
            logger.info("k8s_set_replicas_success", namespace=namespace, deployment=deployment_name, replicas=replicas)
        except Exception as e:
            logger.error("k8s_set_replicas_failed", namespace=namespace, deployment=deployment_name, replicas=replicas, error=str(e))
            raise


async def query_prometheus_metric(prometheus_url: str, query: str) -> float:
    """Helper to query instant vector metric value from Prometheus API."""
    url = f"{prometheus_url.rstrip('/')}/api/v1/query"
    try:
        async with httpx.AsyncClient(timeout=5.0) as client_http:
            response = await client_http.get(url, params={"query": query})
            response.raise_for_status()
            data = response.json()
            if data.get("status") == "success":
                result = data.get("data", {}).get("result", [])
                if result:
                    val_str = result[0]["value"][1]
                    return float(val_str)
            else:
                logger.warning("prometheus_query_status_failed", query=query, response=data)
    except Exception as e:
        logger.warning("prometheus_query_error", query=query, error=str(e))
    return 0.0


class AutoscalerController:
    """Autoscaler controller that runs the reconciliation loop."""

    def __init__(self, scaler: K8sScaler):
        self.scaler = scaler
        self.first_demote_request_time: Optional[float] = None

    async def reconcile(self):
        """Run a single reconciliation step."""
        # 1. Fetch metrics from Prometheus
        # Query queue depth (Redis pending tasks)
        queue_depth = await query_prometheus_metric(settings.prometheus_url, "loadforge_queue_depth")
        # Query count of active workers (1 - idle)
        active_workers = await query_prometheus_metric(settings.prometheus_url, "sum(1 - loadforge_worker_idle)")
        # Query total worker count
        total_workers = await query_prometheus_metric(settings.prometheus_url, "count(loadforge_worker_idle)")

        utilization = active_workers / total_workers if total_workers > 0 else 0.0

        # 2. Get current replica count
        try:
            current_replicas = self.scaler.get_replicas(
                namespace=settings.kubernetes_namespace,
                deployment_name=settings.worker_deployment_name,
            )
        except Exception:
            # Error logging already handled in scaler
            return

        # 3. Calculate desired replica count
        # Formula: desired_workers = ceil(queue_depth / tasks_per_worker)
        calculated_desired = math.ceil(queue_depth / settings.tasks_per_worker)
        
        # Clamp desired replica count to [min_workers, max_workers]
        desired_replicas = max(settings.min_workers, min(settings.max_workers, calculated_desired))

        logger.info(
            "reconciliation_loop_metrics",
            queue_depth=queue_depth,
            active_workers=active_workers,
            total_workers=total_workers,
            utilization=f"{utilization * 100:.1f}%",
            current_replicas=current_replicas,
            calculated_desired=calculated_desired,
            desired_replicas=desired_replicas,
        )

        current_time = time.time()

        # 4. Scale up decision
        if desired_replicas > current_replicas:
            logger.info(
                "scale_up_triggered",
                current=current_replicas,
                desired=desired_replicas,
                reason=f"Queue depth ({queue_depth}) requires more workers",
            )
            try:
                self.scaler.set_replicas(
                    namespace=settings.kubernetes_namespace,
                    deployment_name=settings.worker_deployment_name,
                    replicas=desired_replicas,
                )
            except Exception:
                pass
            # Reset demote timer
            self.first_demote_request_time = None

        # 5. Scale down decision
        elif desired_replicas < current_replicas:
            # Safety check: are workers actively running tasks?
            # If the number of active workers is higher than the desired scale-down target,
            # we defer the scale down to avoid killing running workers.
            if active_workers > desired_replicas:
                logger.info(
                    "scale_down_deferred",
                    current=current_replicas,
                    desired=desired_replicas,
                    active_workers=active_workers,
                    reason="Active workers are running tasks. Deferring scale down until idle.",
                )
                self.first_demote_request_time = None  # Reset timer
            else:
                if self.first_demote_request_time is None:
                    self.first_demote_request_time = current_time
                    logger.info(
                        "scale_down_pending",
                        current=current_replicas,
                        desired=desired_replicas,
                        cooldown_seconds=settings.scale_down_cooldown_seconds,
                    )
                else:
                    elapsed = current_time - self.first_demote_request_time
                    if elapsed >= settings.scale_down_cooldown_seconds:
                        logger.info(
                            "scale_down_triggered",
                            current=current_replicas,
                            desired=desired_replicas,
                            reason=f"Queue depth has been low for {elapsed:.1f}s (cooldown threshold: {settings.scale_down_cooldown_seconds}s)",
                        )
                        try:
                            self.scaler.set_replicas(
                                namespace=settings.kubernetes_namespace,
                                deployment_name=settings.worker_deployment_name,
                                replicas=desired_replicas,
                            )
                        except Exception:
                            pass
                        self.first_demote_request_time = None
                    else:
                        logger.debug(
                            "scale_down_cooldown_active",
                            current=current_replicas,
                            desired=desired_replicas,
                            elapsed_seconds=round(elapsed, 1),
                            cooldown_threshold=settings.scale_down_cooldown_seconds,
                        )

        # 6. Replicas are at desired level
        else:
            if self.first_demote_request_time is not None:
                logger.debug("scale_down_cancelled", reason="Desired replica target matches or exceeds current replicas")
                self.first_demote_request_time = None


async def main():
    """Main execution entrypoint for the autoscaler service."""
    logger.info(
        "starting_autoscaler",
        prometheus_url=settings.prometheus_url,
        namespace=settings.kubernetes_namespace,
        deployment=settings.worker_deployment_name,
        min_workers=settings.min_workers,
        max_workers=settings.max_workers,
        tasks_per_worker=settings.tasks_per_worker,
        scale_interval=settings.scale_interval_seconds,
        cooldown=settings.scale_down_cooldown_seconds,
    )

    scaler = K8sScaler()
    controller = AutoscalerController(scaler)

    try:
        while True:
            await controller.reconcile()
            await asyncio.sleep(settings.scale_interval_seconds)
    except asyncio.CancelledError:
        logger.info("autoscaler_loop_cancelled")
    except Exception as e:
        logger.critical("autoscaler_crashed", error=str(e))


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("autoscaler_stopped_by_user")
