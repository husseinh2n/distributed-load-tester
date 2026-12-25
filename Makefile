# ─────────────────────────────────────────────────────────────────────────────
# Makefile — Build, test, and deploy targets
# ─────────────────────────────────────────────────────────────────────────────
# Usage: make <target>
# Run `make help` to see all available targets.
# ─────────────────────────────────────────────────────────────────────────────

.PHONY: help dev build push test lint clean k8s-apply k8s-delete docker-up docker-down

# ── Variables ─────────────────────────────────────────────────────────────────
REGISTRY ?= loadforge
VERSION  ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo "dev")
K8S_NS   ?= loadforge

# ── Help ──────────────────────────────────────────────────────────────────────
help: ## Show this help message
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

# ── Local Development ────────────────────────────────────────────────────────
dev: ## Run orchestrator locally (requires PostgreSQL + Redis running)
	cd . && python -m uvicorn src.orchestrator.main:app --reload --host 0.0.0.0 --port 8000

install: ## Install all dependencies for local development
	pip install -r requirements/orchestrator.txt
	pip install -r requirements/worker.txt
	pip install -r requirements/autoscaler.txt
	pip install pytest pytest-asyncio httpx

# ── Docker ────────────────────────────────────────────────────────────────────
build: ## Build all Docker images
	docker build -f docker/Dockerfile.orchestrator -t $(REGISTRY)/orchestrator:$(VERSION) .
	docker build -f docker/Dockerfile.worker -t $(REGISTRY)/worker:$(VERSION) .
	docker build -f docker/Dockerfile.autoscaler -t $(REGISTRY)/autoscaler:$(VERSION) .
	docker build -f docker/Dockerfile.demo-target -t $(REGISTRY)/demo-target:$(VERSION) .
	@echo "Built orchestrator, worker, autoscaler, and demo-target images ($(VERSION))"

docker-up: ## Start full stack with Docker Compose
	docker compose up --build -d

docker-down: ## Stop Docker Compose stack
	docker compose down -v

# ── Kubernetes ────────────────────────────────────────────────────────────────
k8s-apply: ## Deploy to Kubernetes
	kubectl apply -f k8s/namespace.yaml
	kubectl apply -f k8s/secrets/
	kubectl apply -f k8s/network-policies/
	kubectl apply -f k8s/postgres/
	kubectl apply -f k8s/redis/
	kubectl apply -f k8s/orchestrator/
	kubectl apply -f k8s/worker/
	kubectl apply -f k8s/prometheus/
	kubectl apply -f k8s/grafana/
	kubectl apply -f k8s/autoscaler/
	@echo "Deployed to namespace $(K8S_NS)"

k8s-delete: ## Remove from Kubernetes
	kubectl delete namespace $(K8S_NS) --ignore-not-found
	@echo "Deleted namespace $(K8S_NS)"

k8s-status: ## Check deployment status
	kubectl -n $(K8S_NS) get pods,svc,deploy,statefulset

k8s-logs: ## Tail orchestrator logs
	kubectl -n $(K8S_NS) logs -f deploy/orchestrator

k8s-logs-worker: ## Tail worker logs
	kubectl -n $(K8S_NS) logs -f deploy/worker --all-containers

# ── Testing ───────────────────────────────────────────────────────────────────
test: ## Run unit tests
	python -m pytest tests/ -v --tb=short

# ── Linting ───────────────────────────────────────────────────────────────────
lint: ## Run linters
	python -m py_compile src/orchestrator/main.py
	python -m py_compile src/orchestrator/config.py
	python -m py_compile src/orchestrator/models/schemas.py
	python -m py_compile src/orchestrator/models/database.py
	python -m py_compile src/orchestrator/services/store.py
	python -m py_compile src/orchestrator/services/broker.py
	python -m py_compile src/orchestrator/services/aggregator.py
	python -m py_compile src/orchestrator/api/routes.py
	python -m py_compile src/orchestrator/api/middleware.py
	python -m py_compile src/worker/main.py
	python -m py_compile src/worker/config.py
	python -m py_compile src/worker/consumer.py
	python -m py_compile src/worker/executor.py
	python -m py_compile src/worker/metrics.py
	python -m py_compile src/autoscaler/main.py
	python -m py_compile src/autoscaler/config.py
	python -m py_compile src/demo_target/main.py
	python -m py_compile src/orchestrator/api/auth.py
	python -m py_compile src/orchestrator/api/rate_limiter.py
	@echo "All files compile successfully"

# ── Cleanup ───────────────────────────────────────────────────────────────────
clean: ## Remove build artifacts
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete 2>/dev/null || true
