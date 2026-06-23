# LoadForge — Architecture Document

## Overview

LoadForge is a distributed load testing platform that orchestrates HTTP load tests across a fleet of containerized worker pods. It is built with **learning distributed systems and DevSecOps** as a primary goal.

## System Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        CONTROL PLANE                            │
│                                                                 │
│   ┌──────────────┐     ┌─────────────┐     ┌──────────────┐   │
│   │ Orchestrator  │────▶│  PostgreSQL  │     │  Autoscaler   │  │
│   │  (FastAPI)    │     │  (configs,   │     │  (custom K8s  │  │
│   │              │     │   results)   │     │   controller) │  │
│   └──────┬───────┘     └─────────────┘     └──────┬───────┘   │
│          │                                         │           │
│          │ publish tasks                query Prometheus       │
│          ▼                                  + K8s API          │
│   ┌──────────────┐                                             │
│   │    Redis      │                                            │
│   │   Streams     │◀── Consumer Groups ──┐                     │
│   │  (task queue) │                      │                     │
│   └──────────────┘                      │                     │
└─────────────────────────────────────────┼─────────────────────┘
                                          │
┌─────────────────────────────────────────┼─────────────────────┐
│                      DATA PLANE         │                      │
│                                         │                      │
│   ┌────────────┐  ┌────────────┐  ┌────┴───────┐             │
│   │ Worker Pod │  │ Worker Pod │  │ Worker Pod │  ... (N)     │
│   │  (asyncio  │  │  (asyncio  │  │  (asyncio  │             │
│   │   + httpx) │  │   + httpx) │  │   + httpx) │             │
│   └─────┬──────┘  └─────┬──────┘  └─────┬──────┘             │
│         │               │               │                     │
│         └───────────────┼───────────────┘                     │
│                         │ /metrics endpoints                  │
│                         ▼                                     │
│   ┌──────────────────────────────────────┐                    │
│   │           Prometheus                  │                    │
│   │  (scrapes worker + orchestrator pods) │                    │
│   └──────────────┬───────────────────────┘                    │
│                  │                                             │
│                  ▼                                             │
│   ┌──────────────────────────────────────┐                    │
│   │            Grafana                    │                    │
│   │   (real-time dashboards)             │                    │
│   └──────────────────────────────────────┘                    │
│                                                                │
│                    OBSERVABILITY PLANE                          │
└────────────────────────────────────────────────────────────────┘
```

## Component Responsibilities

| Component | Responsibility | Stateful? | K8s Resource |
|-----------|---------------|-----------|--------------|
| Orchestrator | Accept test configs, publish tasks, serve results API | No | Deployment |
| PostgreSQL | Persist test configs and aggregated results | Yes | StatefulSet |
| Redis | Message broker (task queue via Streams) | No (ephemeral) | Deployment |
| Worker | Execute HTTP requests, report metrics | No | Deployment (scaled) |
| Autoscaler | Monitor queue depth, scale worker pods | No | Deployment |
| Prometheus | Scrape and store time-series metrics | Yes | Deployment/StatefulSet |
| Grafana | Visualize metrics dashboards | No | Deployment |

## Request Flow

### Creating a Load Test

```
1. Client → POST /api/v1/tests (JSON body with target URL, concurrency, etc.)
2. Orchestrator validates input (Pydantic schema validation)
3. Orchestrator stores config in PostgreSQL (status: PENDING)
4. Orchestrator publishes N task batches to Redis Streams
5. Orchestrator updates status to RUNNING
6. Response → 201 Created with test ID

Workers (asynchronous):
7. Workers consume task batches from Redis Streams (consumer groups)
8. Each worker fires concurrent HTTP requests (asyncio + httpx)
9. Workers report metrics to Prometheus (/metrics endpoint)
10. When all batches complete, results are aggregated and stored
```

### Autoscaling Loop

```
Every 15 seconds:
1. Autoscaler queries Prometheus for queue_depth and worker_utilization
2. Calculate desired_workers = ceil(pending_tasks / tasks_per_worker_per_second)
3. Clamp to [min_workers, max_workers]
4. If desired > current → PATCH worker Deployment replicas (scale up)
5. If desired < current for cooldown_period → scale down
```

## Design Decisions

Detailed trade-off analysis for each technology choice is documented in [TRADE_OFFS.md](./TRADE_OFFS.md).

## Security Model

Security considerations and implementation details are documented in [SECURITY.md](./SECURITY.md).
