# LoadForge

[![CI](https://github.com/husseinh2n/distributed-load-tester/actions/workflows/ci.yml/badge.svg)](https://github.com/husseinh2n/distributed-load-tester/actions/workflows/ci.yml)
[![Live Demo](https://img.shields.io/badge/Live%20Demo-GitHub%20Pages-6366f1?logo=github)](https://husseinh2n.github.io/distributed-load-tester/)
[![Python 3.12](https://img.shields.io/badge/Python-3.12-3776ab?logo=python&logoColor=white)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-34d399.svg)](https://opensource.org/licenses/MIT)

A distributed HTTP load testing platform with containerized async workers, Redis Streams task/result pipelines, PostgreSQL persistence, Prometheus/Grafana observability, a custom Kubernetes autoscaler, and a real-time web dashboard with an interactive zero-backend **Demo Mode**.

---

## Try the Interactive Demo

**[Launch the Live Dashboard on GitHub Pages →](https://husseinh2n.github.io/distributed-load-tester/)**

No hosting or backend setup required to explore:
- **Interactive Demo Mode** (auto-enabled on GitHub Pages) runs a client-side simulation of Redis Streams batching, distributed worker pods, tail-latency percentiles (`p50`/`p95`/`p99`), error classification, and the Kubernetes autoscaler reconciliation loop (scale-up + cooldown scale-down).
- **Live Cluster Mode** (auto-enabled when served from `http://localhost:8000`) connects directly to the FastAPI Orchestrator API to launch and cancel real distributed load tests with aggregated PostgreSQL results.

> **Repo setup note:** To publish the live demo automatically, enable GitHub Pages under **Settings → Pages → Source → GitHub Actions** once pushed to `master`.

---

## Architecture

```mermaid
flowchart LR
    UI["Web Dashboard\n(Chart.js / GitHub Pages)"] -->|HTTP / REST| Orch["Orchestrator API\n(FastAPI + Aggregator)"]
    Orch <--> PG[("PostgreSQL\nconfigs & results")]
    Orch -->|XADD tasks| Redis[("Redis Streams\ntasks & results")]
    Redis -->|XREADGROUP workers| W1["Worker Pods\n(asyncio + httpx)"]
    W1 -->|XADD results| Redis
    Redis -->|XREADGROUP aggregators| Orch
    W1 -->|HTTP load| Target["Target Service\n(or built-in demo-target)"]
    W1 -->|/metrics| Prom["Prometheus"]
    Orch -->|/metrics| Prom
    Prom --> Graf["Grafana\nDashboards"]
    Auto["Custom Autoscaler\n(K8s Controller)"] -->|Query lag/utilization| Prom
    Auto -->|PATCH replicas| W1
```

**Full architecture documentation:** [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)

---

## Quick Start

### Option 1: Docker Compose (Dashboard + Workers + Safe Local Target)

```bash
docker compose up --build
```

Services started locally:
| Service | URL |
|---------|-----|
| **LoadForge Web Dashboard** | http://localhost:8000 |
| **Swagger / OpenAPI Docs** | http://localhost:8000/docs |
| **Grafana** | http://localhost:3000 |
| **Prometheus** | http://localhost:9090 |
| **Built-in Demo Target** | http://localhost:8080 (`/fast`, `/slow?ms=150`, `/flaky?error_rate=0.15`) |

> Inside Docker Compose, workers can safely hit `http://demo-target:8080/fast`, `http://demo-target:8080/slow?ms=150`, or `http://demo-target:8080/flaky?error_rate=0.15` with zero external traffic.

### Option 2: GitHub Codespaces (1-Click Browser Sandbox)

This repository includes [`.devcontainer/devcontainer.json`](.devcontainer/devcontainer.json) with Docker-in-Docker and pre-forwarded ports (`8000`, `3000`, `9090`, `8080`). Open in Codespaces and run `docker compose up --build`.

### Option 3: Kubernetes

```bash
make build
make k8s-apply
make k8s-status
```

### Option 4: Local Python Development

```bash
make install
docker compose up postgres redis demo-target -d
make dev
```

---

## API Usage

### Create a load test (safe local target)

```bash
curl -X POST http://localhost:8000/api/v1/tests \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Demo target benchmark",
    "target_url": "http://demo-target:8080/fast",
    "method": "GET",
    "total_requests": 2000,
    "concurrency": 50,
    "timeout_seconds": 10
  }'
```

### Inspect tests, results, stats & health

```bash
curl http://localhost:8000/api/v1/tests
curl http://localhost:8000/api/v1/tests/<test_id>/results
curl http://localhost:8000/api/v1/stats
curl http://localhost:8000/healthz    # Liveness
curl http://localhost:8000/readyz     # Readiness
```

When `AUTH_ENABLED=true`, include `-H "X-API-Key: <your-key>"` on `/api/*` requests.

---

## Project Structure

```
src/
├── orchestrator/     # FastAPI API server, Redis results aggregator, auth, rate limiting
├── worker/           # Redis Streams consumer & async httpx load executor
├── autoscaler/       # Custom K8s controller scaling workers from Prometheus metrics
└── demo_target/      # Safe local HTTP target (/fast, /slow, /flaky)
dashboard/            # Zero-build SPA (HTML/CSS/JS + Chart.js) with Live & Demo modes
k8s/                  # Kubernetes manifests, RBAC, Secrets, NetworkPolicies, HPA
docker/               # Multi-stage Dockerfiles, Prometheus & Grafana provisioning
.github/workflows/    # CI (lint, tests, K8s YAML, Docker builds) & GitHub Pages deploy
.devcontainer/        # GitHub Codespaces configuration
docs/                 # Architecture, trade-offs, security docs
tests/                # Unit tests for schemas, broker, executor, aggregator, autoscaler, security
```

## Documentation

| Document | Description |
|----------|-------------|
| [ARCHITECTURE.md](docs/ARCHITECTURE.md) | System design and component responsibilities |
| [TRADE_OFFS.md](docs/TRADE_OFFS.md) | Every design decision with alternatives considered |
| [SECURITY.md](docs/SECURITY.md) | Threat model and security controls |

## Development Phases

- [x] **Phase 1**: Foundation — API, models, Docker, K8s manifests
- [x] **Phase 2**: Workers & message broker (Redis Streams)
- [x] **Phase 3**: Metrics & observability (Prometheus + Grafana)
- [x] **Phase 4**: Autoscaler (custom K8s controller)
- [x] **Phase 5**: Security hardening (NetworkPolicies, Secrets, RBAC, Auth, Rate Limiting)
- [x] **Phase 6**: Results aggregation & Web Dashboard (with Interactive Demo Mode)
- [x] **Phase 7**: CI/CD, GitHub Pages deploy, safe local demo target & Codespaces readiness

## License

MIT
