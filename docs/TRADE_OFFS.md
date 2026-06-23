# Trade-Off Analysis

This document captures every significant design decision made in this project, the alternatives considered, and why we chose what we chose.

## Message Broker: Redis Streams

### Options Considered

| Option | Throughput | Durability | Consumer Groups | Complexity | Replay |
|--------|-----------|------------|-----------------|------------|--------|
| **Redis Streams ✅** | ~100K msg/s | Optional (AOF/RDB) | ✅ Native | Low | ✅ XRANGE |
| RabbitMQ | ~50K msg/s | ✅ (disk-backed) | ✅ (competing consumers) | Medium | ❌ |
| Apache Kafka | ~1M msg/s | ✅ (replicated log) | ✅ (consumer groups) | High | ✅ Offset reset |
| NATS JetStream | ~200K msg/s | ✅ (Raft-based) | ✅ | Low-Medium | ✅ |

### Why Redis Streams?

1. **We already need Redis** for rate limiting and caching — adding Streams avoids another dependency
2. **Consumer groups** prevent duplicate work across workers (same semantics as Kafka consumer groups)
3. **ACK semantics** — if a worker crashes, unACK'd messages can be reclaimed via XCLAIM
4. **Simplicity** — no separate cluster to manage (Kafka needs ZooKeeper/KRaft, RabbitMQ needs Erlang)

### When Redis Streams would be WRONG:
- **Multi-datacenter replication**: Kafka excels here; Redis Streams is single-node
- **Message replay at scale**: Kafka retains messages for days/weeks; Redis Streams retention is memory-bound
- **Guaranteed ordering with partitioning**: Kafka partitions provide ordered processing per partition key

---

## Database: PostgreSQL

### Options Considered

| Option | ACID | Schema | Scaling | JSON Support | Async Python |
|--------|------|--------|---------|--------------|-------------|
| **PostgreSQL ✅** | ✅ Full | Strict + JSONB | Vertical (read replicas) | ✅ JSONB | ✅ asyncpg |
| MongoDB | Tunable | Flexible | Horizontal (sharding) | ✅ Native | ✅ motor |
| SQLite | ✅ | Strict | ❌ | ❌ | Limited |
| CockroachDB | ✅ | Strict | Horizontal | ✅ JSONB | ✅ asyncpg |

### Why PostgreSQL?
- **ACID guarantees**: Test configs must be reliably stored — eventual consistency is not acceptable for "did this test actually get created?"
- **JSONB columns**: Store flexible fields (headers, error distributions) without a migration for every new field
- **asyncpg**: The fastest PostgreSQL driver for Python, purpose-built for asyncio
- **Ecosystem**: Every managed database service supports PostgreSQL (RDS, Cloud SQL, Azure Database)

### When PostgreSQL would be WRONG:
- **Storing individual request results**: 100K rows per test × 100 tests = 10M rows of time-series data that Prometheus handles better
- **Sub-millisecond latency requirements**: Redis/DynamoDB would be faster for simple key-value lookups

---

## Metrics: Prometheus + Grafana

### Pull vs Push Model

```
PULL MODEL (Prometheus):
  Prometheus → scrapes /metrics → Worker Pod
  - Worker exposes metrics at an HTTP endpoint
  - Prometheus periodically fetches them

PUSH MODEL (InfluxDB, Datadog):
  Worker Pod → pushes metrics → Metrics Server
  - Worker actively sends metrics to a remote endpoint
  - Requires outbound network access from workers
```

### Why Pull?
1. **Security**: Workers don't need outbound network access. In a K8s NetworkPolicy, workers can be fully isolated from the internet — Prometheus reaches IN to them
2. **Service discovery**: In K8s, Prometheus uses pod annotations to auto-discover targets. No configuration per worker needed
3. **Backpressure**: If Prometheus is down, workers aren't affected (they just serve stale metrics). With push, workers would queue up metrics in memory

### When Push would be better:
- **Short-lived jobs**: Prometheus can miss metrics from pods that live <30 seconds (the scrape interval). Prometheus Pushgateway solves this, but adds complexity
- **High-cardinality metrics**: Push systems like InfluxDB handle high-cardinality better (Prometheus struggles with >10K time series per metric)

---

## Kubernetes: Deployment Strategy

### StatefulSet vs Deployment

| Workload | Resource | Why? |
|----------|----------|------|
| Orchestrator | **Deployment** | Stateless — all state in PostgreSQL/Redis |
| Worker | **Deployment** | Stateless — pulls tasks, fires requests, reports metrics |
| Autoscaler | **Deployment** | Stateless — queries Prometheus, patches K8s API |
| PostgreSQL | **StatefulSet** | Needs stable storage (PVC), stable DNS name |
| Redis | **Deployment** | Used as ephemeral broker — data loss is recoverable |
| Prometheus | **StatefulSet** (prod) | Needs persistent storage for time-series data |

### Key principle: **Default to Deployment unless you need StatefulSet guarantees.**
StatefulSets are more complex (ordered rolling updates, PVC management, headless services) and should only be used when you need:
- Stable network identity (DNS per pod)
- Stable persistent storage (PVC per pod)
- Ordered deployment and scaling

---

## Autoscaling: Custom Controller vs HPA

### How our custom autoscaler works:
```python
# Simplified control loop
while True:
    queue_depth = prometheus.query("loadforge_queue_depth")
    current_replicas = k8s.get_deployment("worker").replicas
    
    desired = math.ceil(queue_depth / TASKS_PER_WORKER_PER_INTERVAL)
    desired = max(MIN_WORKERS, min(desired, MAX_WORKERS))
    
    if desired > current_replicas:
        k8s.scale("worker", desired)  # Scale up immediately
    elif desired < current_replicas:
        if time_since_last_scale_down > COOLDOWN:
            k8s.scale("worker", desired)  # Scale down with cooldown
    
    sleep(15)
```

### Why build our own first?
- **Learning**: You understand exactly how scaling decisions are made
- **Transparency**: Custom metrics (queue depth) drive scaling, not just CPU/memory
- **Control**: We implement cooldown, hysteresis, and clamping explicitly

### When to switch to HPA:
- When you need **metrics adapter** integration (custom metrics in HPA v2)
- When you want **battle-tested** scaling behavior
- When you don't want to maintain custom scaling code

We include HPA manifests for comparison (Phase 4) so you can see both approaches.
