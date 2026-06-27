"""
Prometheus metrics for the worker service.

These metrics are scraped by Prometheus from each worker pod's /metrics
endpoint. They capture what matters for a load testing worker:
- How many requests were sent, and how fast
- Latency distribution of target responses
- Error breakdown by type
- Worker utilization (are we busy or idle?)

METRIC DESIGN FOR DISTRIBUTED WORKERS
──────────────────────────────────────
Each worker pod exposes its OWN metrics. Prometheus scrapes all pods
and aggregates. This means:

  Total RPS = sum(rate(loadforge_worker_requests_total[1m])) across all pods

  P99 latency = histogram_quantile(0.99,
      sum(rate(loadforge_worker_request_duration_seconds_bucket[5m])) by (le)
  )

The key insight: Histograms can be aggregated across pods (sum the buckets),
but Summaries cannot. This is WHY we use Histogram, not Summary.

LABEL CARDINALITY WARNING
─────────────────────────
We label by `test_id` -- this is acceptable because:
- Tests are finite (maybe hundreds, not millions)
- Old test series expire via Prometheus retention
- We need per-test breakdown for the results dashboard

We do NOT label by `target_url` -- URLs can have query params, path params,
etc. that would cause cardinality explosion.
"""

from prometheus_client import Counter, Gauge, Histogram, Info

# -- Worker identity --
WORKER_INFO = Info(
    "loadforge_worker",
    "Worker instance metadata",
)

# -- Request metrics --
REQUESTS_TOTAL = Counter(
    "loadforge_worker_requests_total",
    "Total HTTP requests executed by this worker",
    labelnames=["test_id", "method", "status_class"],
    # status_class: "2xx", "3xx", "4xx", "5xx", "error"
    # NOT the full status code -- that would be high cardinality
)

REQUEST_DURATION = Histogram(
    "loadforge_worker_request_duration_seconds",
    "HTTP request duration in seconds (target response time)",
    labelnames=["test_id"],
    # Buckets tuned for typical web API latencies.
    # Range from 1ms to 30s covers everything from cache hits to timeouts.
    buckets=[
        0.001, 0.005, 0.01, 0.025, 0.05, 0.075,
        0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 10.0, 30.0,
    ],
)

ERRORS_TOTAL = Counter(
    "loadforge_worker_errors_total",
    "Total failed requests by error type",
    labelnames=["test_id", "error_type"],
    # error_type: "timeout", "connection_error", "ssl_error", "too_many_redirects", etc.
)

BYTES_RECEIVED = Counter(
    "loadforge_worker_bytes_received_total",
    "Total response bytes received",
    labelnames=["test_id"],
)

# -- Worker state metrics --
ACTIVE_CONNECTIONS = Gauge(
    "loadforge_worker_active_connections",
    "Number of currently in-flight HTTP requests",
)

BATCHES_PROCESSED = Counter(
    "loadforge_worker_batches_processed_total",
    "Total task batches consumed and completed",
)

BATCH_PROCESSING_DURATION = Histogram(
    "loadforge_worker_batch_duration_seconds",
    "Time to process an entire task batch",
    buckets=[1.0, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0],
)

WORKER_IDLE = Gauge(
    "loadforge_worker_idle",
    "1 if the worker is idle (waiting for tasks), 0 if processing",
)
