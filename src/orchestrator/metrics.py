"""
Prometheus metrics definitions for the orchestrator.

WHY DEFINE METRICS IN A SEPARATE MODULE?
────────────────────────────────────────
1. Single source of truth — no duplicate metric names across handlers
2. Avoids "metric already registered" errors (Prometheus client raises
   if you try to create the same metric twice)
3. Easy to audit — all metrics in one file = easy review for cardinality issues

METRIC NAMING CONVENTIONS (Prometheus best practices):
──────────────────────────────────────────────────────
- Prefix with application name: `loadforge_`
- Use snake_case
- Include unit as suffix: `_seconds`, `_bytes`, `_total`
- Counters end in `_total` (Prometheus convention)
- Use labels sparingly — each label combination creates a new time series.
  High cardinality labels (like user_id) can kill Prometheus.

METRIC TYPES:
─────────────
- Counter: Only goes up (requests_total, errors_total)
- Gauge: Can go up and down (active_workers, queue_depth)
- Histogram: Distribution of values (request_duration_seconds)
- Summary: Like histogram but calculates quantiles client-side (we avoid these — 
  they can't be aggregated across pods, which defeats the purpose in K8s)
"""

from prometheus_client import Counter, Gauge, Histogram, Info

# ─── Application Info ─────────────────────────────────────────────────────────

APP_INFO = Info(
    "loadforge",
    "Distributed Load Testing Platform metadata",
)

# ─── API Metrics ──────────────────────────────────────────────────────────────

API_REQUESTS_TOTAL = Counter(
    "loadforge_api_requests_total",
    "Total API requests received by the orchestrator",
    labelnames=["method", "endpoint", "status_code"],
)

API_REQUEST_DURATION = Histogram(
    "loadforge_api_request_duration_seconds",
    "API request duration in seconds",
    labelnames=["method", "endpoint"],
    # Custom buckets tuned for API latencies (not load test latencies)
    buckets=[0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0],
)

# ─── Test Lifecycle Metrics ───────────────────────────────────────────────────

TESTS_CREATED_TOTAL = Counter(
    "loadforge_tests_created_total",
    "Total number of load tests created",
)

TESTS_ACTIVE = Gauge(
    "loadforge_tests_active",
    "Number of currently running load tests",
)

# ─── Broker Metrics ──────────────────────────────────────────────────────────

QUEUE_DEPTH = Gauge(
    "loadforge_queue_depth",
    "Number of pending task messages in Redis Streams",
)

TASKS_PUBLISHED_TOTAL = Counter(
    "loadforge_tasks_published_total",
    "Total number of task batches published to the broker",
)

# ─── Security Metrics (Phase 5) ──────────────────────────────────────────────

AUTH_FAILURES_TOTAL = Counter(
    "loadforge_auth_failures_total",
    "Total number of authentication failures",
    labelnames=["reason"],  # "missing_key", "invalid_key"
)

RATE_LIMIT_HITS_TOTAL = Counter(
    "loadforge_rate_limit_hits_total",
    "Total number of requests rejected by rate limiting",
    labelnames=["client_ip"],
)
