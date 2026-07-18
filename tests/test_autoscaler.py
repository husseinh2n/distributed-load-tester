"""
Unit tests for the autoscaler controller.
"""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.autoscaler.config import settings
from src.autoscaler.main import AutoscalerController, K8sScaler


@pytest.mark.asyncio
async def test_autoscaler_scales_up_immediately():
    """Verify that the autoscaler scales up immediately if desired > current."""
    mock_scaler = MagicMock(spec=K8sScaler)
    mock_scaler.get_replicas.return_value = 2
    mock_scaler.set_replicas = MagicMock()

    controller = AutoscalerController(mock_scaler)

    # Mock Prometheus queries:
    # 1. queue_depth = 10
    # 2. active_workers = 2
    # 3. total_workers = 2
    # Settings: tasks_per_worker = 2.0. Desired = ceil(10 / 2.0) = 5.
    # desired (5) > current (2) -> Scale up immediately!
    with patch("src.autoscaler.main.query_prometheus_metric") as mock_query:
        mock_query.side_effect = [10.0, 2.0, 2.0]

        await controller.reconcile()

        mock_scaler.set_replicas.assert_called_once_with(
            namespace=settings.kubernetes_namespace,
            deployment_name=settings.worker_deployment_name,
            replicas=5,
        )
        assert controller.first_demote_request_time is None


@pytest.mark.asyncio
async def test_autoscaler_scale_down_cooldown_pending():
    """Verify scale down is not executed until cooldown expires."""
    mock_scaler = MagicMock(spec=K8sScaler)
    mock_scaler.get_replicas.return_value = 5
    mock_scaler.set_replicas = MagicMock()

    controller = AutoscalerController(mock_scaler)

    # Mock Prometheus queries:
    # 1. queue_depth = 4 -> Desired = ceil(4 / 2) = 2.
    # 2. active_workers = 1
    # 3. total_workers = 5
    # desired (2) < current (5) -> Scale down requested. Cooldown starts.
    with patch("src.autoscaler.main.query_prometheus_metric") as mock_query:
        mock_query.side_effect = [4.0, 1.0, 5.0]

        # First reconcile sets the timestamp but does not trigger scale down yet
        await controller.reconcile()

        mock_scaler.set_replicas.assert_not_called()
        assert controller.first_demote_request_time is not None

        # Re-run immediately (no time has passed)
        mock_query.side_effect = [4.0, 1.0, 5.0]
        await controller.reconcile()
        mock_scaler.set_replicas.assert_not_called()


@pytest.mark.asyncio
async def test_autoscaler_scale_down_triggers_after_cooldown():
    """Verify scale down is executed once cooldown expires."""
    mock_scaler = MagicMock(spec=K8sScaler)
    mock_scaler.get_replicas.return_value = 5
    mock_scaler.set_replicas = MagicMock()

    controller = AutoscalerController(mock_scaler)
    controller.first_demote_request_time = 1000.0  # Set mock timestamp in the past

    # Mock time.time() to represent current time > cooldown threshold
    # Settings: scale_down_cooldown_seconds = 60. So time = 1070.0 is 70s later.
    with patch("src.autoscaler.main.query_prometheus_metric") as mock_query, \
         patch("time.time", return_value=1070.0):
        mock_query.side_effect = [4.0, 1.0, 5.0]

        await controller.reconcile()

        mock_scaler.set_replicas.assert_called_once_with(
            namespace=settings.kubernetes_namespace,
            deployment_name=settings.worker_deployment_name,
            replicas=2,
        )
        assert controller.first_demote_request_time is None


@pytest.mark.asyncio
async def test_autoscaler_scale_down_deferred_if_workers_active():
    """Verify scale down is deferred if active_workers > desired_replicas."""
    mock_scaler = MagicMock(spec=K8sScaler)
    mock_scaler.get_replicas.return_value = 5
    mock_scaler.set_replicas = MagicMock()

    controller = AutoscalerController(mock_scaler)

    # Mock Prometheus queries:
    # 1. queue_depth = 4 -> Desired = ceil(4 / 2) = 2.
    # 2. active_workers = 4 (even though queue_depth is low, workers are still busy)
    # 3. total_workers = 5
    # active_workers (4) > desired (2) -> Scale down must be deferred to protect running tests.
    with patch("src.autoscaler.main.query_prometheus_metric") as mock_query:
        mock_query.side_effect = [4.0, 4.0, 5.0]

        await controller.reconcile()

        mock_scaler.set_replicas.assert_not_called()
        assert controller.first_demote_request_time is None  # Resets any active demotion timer


@pytest.mark.asyncio
async def test_autoscaler_scale_down_cancelled_by_high_queue_depth():
    """Verify a pending scale down is cancelled if queue depth jumps back up."""
    mock_scaler = MagicMock(spec=K8sScaler)
    mock_scaler.get_replicas.return_value = 5
    mock_scaler.set_replicas = MagicMock()

    controller = AutoscalerController(mock_scaler)
    controller.first_demote_request_time = 1000.0  # Cooldown is active

    # Mock Prometheus queries showing queue depth has recovered:
    # 1. queue_depth = 10 -> Desired = ceil(10 / 2) = 5 (equals current_replicas)
    with patch("src.autoscaler.main.query_prometheus_metric") as mock_query:
        mock_query.side_effect = [10.0, 2.0, 5.0]

        await controller.reconcile()

        mock_scaler.set_replicas.assert_not_called()
        assert controller.first_demote_request_time is None  # Cancelled!
