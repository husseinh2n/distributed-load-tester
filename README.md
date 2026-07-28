# LoadForge

A distributed load testing platform with containerized workers, autoscaling, and real-time metrics. Built for learning distributed systems, Kubernetes, and DevSecOps.

## Architecture

```
Client → Orchestrator API (FastAPI) → Redis Streams → Worker Pods (asyncio+httpx)
                ↓                                            ↓
          PostgreSQL                                   Prometheus → Grafana
          (configs)                                    (metrics)
                                    ↑
                              Autoscaler
                         (custom K8s controller)
```

**Full architecture documentation**: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)

## Quick Start

### Prerequisites
- Docker & Docker Compose (for local dev)
- Kubernetes cluster (minikube, kind, or cloud) for K8s deployment
- Python 3.12+ (for local development without Docker)

### Option 1: Docker Compose (fastest)

```bash
# Start the full stack
docker compose up --build

# API is at http://localhost:8000
# Swagger docs at http://localhost:8000/docs
```

### Option 2: Kubernetes

```bash
# Build and push the image (adjust registry as needed)
make build

# Deploy to K8s
make k8s-apply

# Check status
make k8s-status
```

### Option 3: Local development

```bash
# Install dependencies
make install

# Start PostgreSQL + Redis (via Docker)
docker compose up postgres redis -d

# Run the orchestrator
make dev

# API is at http://localhost:8000/docs
```

## Usage

### Create a load test

```bash
curl -X POST http://localhost:8000/api/v1/tests \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Homepage stress test",
    "target_url": "https://httpbin.org/get",
    "method": "GET",
    "total_requests": 1000,
    "concurrency": 50,
    "timeout_seconds": 10
  }'
```

### List all tests

```bash
curl http://localhost:8000/api/v1/tests
```

### Check health

```bash
curl http://localhost:8000/healthz    # Liveness
curl http://localhost:8000/readyz     # Readiness
```

## Project Structure

```
src/
├── orchestrator/     # FastAPI API server
│   └── api/          # Routes, auth, rate limiting
├── worker/           # Load test worker (Phase 2)
└── autoscaler/       # Custom K8s autoscaler (Phase 4)
k8s/                  # Kubernetes manifests
├── secrets/          # K8s Secrets (credentials, API keys)
├── network-policies/ # NetworkPolicies (default-deny + allowlists)
└── ...               # Per-component deployments, services, RBAC
docker/               # Dockerfiles
docs/                 # Architecture, trade-offs, security docs
```

## Documentation

| Document | Description |
|----------|-------------|
| [ARCHITECTURE.md](docs/ARCHITECTURE.md) | System design and component responsibilities |
| [TRADE_OFFS.md](docs/TRADE_OFFS.md) | Every design decision with alternatives considered |
| [SECURITY.md](docs/SECURITY.md) | Threat model and security controls |

## Development Phases

- [x] **Phase 1**: Foundation — API, models, Docker, K8s manifests
- [x] **Phase 2**: Workers & message broker
- [x] **Phase 3**: Metrics & observability (Prometheus + Grafana)
- [x] **Phase 4**: Autoscaler (custom K8s controller)
- [x] **Phase 5**: Security hardening (NetworkPolicies, Secrets, RBAC, Auth, Rate Limiting)
- [ ] **Phase 6**: Dashboard & results aggregation
- [ ] **Phase 7**: CI/CD & production readiness

## License

MIT
