# Security Considerations (DevSecOps)

This document describes the security model of LoadForge and the DevSecOps practices applied throughout the project.

## Threat Model

A load testing platform is inherently dangerous — it's a tool that sends high volumes of HTTP requests. Without proper controls, it can be weaponized as a DDoS tool.

### Attack Vectors

| Threat | Risk | Mitigation | Phase |
|--------|------|------------|-------|
| **SSRF** (Server-Side Request Forgery) | Workers could be directed to hit internal services (169.254.169.254, localhost, private IPs) | URL validation + allowlisting at API layer | Phase 1 ✅ |
| **Resource exhaustion** | Malicious user creates a test with 1M requests at 10K concurrency | Input validation: max bounds on all fields | Phase 1 ✅ |
| **Container escape** | Compromised worker gains host access | Non-root user, read-only rootfs, drop all capabilities | Phase 1 ✅ |
| **Lateral movement** | Compromised pod accesses other services | K8s NetworkPolicies (default-deny + per-component allowlisting) | Phase 5 ✅ |
| **Secret exposure** | Database passwords in environment variables visible in pod spec | K8s Secrets with RBAC, separated from ConfigMaps | Phase 5 ✅ |
| **Unauthorized access** | Anyone can create load tests | API key authentication via X-API-Key header | Phase 5 ✅ |
| **API abuse** | Authenticated user floods the API | Redis-backed rate limiting (60 req/min default) | Phase 5 ✅ |
| **Dependency vulnerabilities** | Known CVEs in Python packages or base images | Trivy scanning in CI/CD | Phase 7 |

## Implemented Controls

### Container Security (Phase 1)

```dockerfile
# Multi-stage build — build tools NOT in final image
FROM python:3.12-slim AS builder
# ... install deps ...

FROM python:3.12-slim AS runtime
# Non-root user
RUN useradd --uid 1000 appuser
USER appuser

# No writable filesystem
# (enforced via K8s securityContext.readOnlyRootFilesystem: true)
```

### Input Validation (Phase 1)

```python
# Pydantic schema prevents SSRF
class TestConfigCreate(BaseModel):
    target_url: HttpUrl  # Only http:// and https://
    total_requests: int = Field(ge=1, le=1_000_000)  # Bounded
    concurrency: int = Field(ge=1, le=10_000)        # Bounded
```

### K8s Security Context (Phase 1)

```yaml
securityContext:
  runAsNonRoot: true
  readOnlyRootFilesystem: true
  allowPrivilegeEscalation: false
  capabilities:
    drop: ["ALL"]
  seccompProfile:
    type: RuntimeDefault  # Phase 5: added seccomp filtering
```

### K8s Secrets — Credential Management (Phase 5)

Sensitive values are stored in K8s Secrets, not ConfigMaps:

```yaml
# k8s/secrets/postgres-secret.yaml
apiVersion: v1
kind: Secret
metadata:
  name: postgres-credentials
type: Opaque
data:
  POSTGRES_PASSWORD: <base64-encoded>
  DATABASE_URL: <base64-encoded>
```

Consumed via `secretKeyRef` in deployments:
```yaml
env:
  - name: DATABASE_URL
    valueFrom:
      secretKeyRef:
        name: postgres-credentials
        key: DATABASE_URL
```

### NetworkPolicies — Network Segmentation (Phase 5)

Default-deny policy blocks ALL traffic, then per-component policies allowlist specific flows:

```
Traffic Flow Map:
─────────────────
External → Orchestrator:8000 (API)
Orchestrator → PostgreSQL:5432 (DB queries)
Orchestrator → Redis:6379 (task publishing)
Workers → Redis:6379 (task consumption)
Workers → External:80,443 (load test HTTP — private IPs blocked)
Prometheus → Orchestrator:8000, Workers:9100 (metrics scraping)
Grafana → Prometheus:9090 (PromQL queries)
Autoscaler → Prometheus:9090, K8s API:443 (scaling decisions)
```

All other traffic is denied (default-deny).

### API Key Authentication (Phase 5)

```python
# All /api/v1/* endpoints require X-API-Key header
async def require_api_key(
    api_key: str = Security(APIKeyHeader(name="X-API-Key")),
) -> str:
    # Constant-time comparison prevents timing attacks
    if not any(hmac.compare_digest(api_key, vk) for vk in valid_keys):
        raise HTTPException(status_code=401)
    return api_key
```

Health endpoints (`/healthz`, `/readyz`, `/metrics`) remain unauthenticated to support K8s probes and Prometheus scraping.

### Rate Limiting (Phase 5)

Redis-backed fixed-window rate limiter on `/api/*` endpoints:
- Default: 60 requests per minute per IP
- Returns `429 Too Many Requests` with `Retry-After` header
- Fail-open: if Redis is down, requests are allowed (availability > rate limiting)

### Audit Logging (Phase 5)

All test creation and cancellation is logged with structured fields:
```json
{
  "event": "audit_test_created",
  "test_id": "abc-123",
  "target_url": "https://example.com",
  "client_ip": "10.0.0.5",
  "api_key_id": "a1b2c3d4e5f6"
}
```

The `api_key_id` is a SHA-256 hash prefix (not the actual key) for correlation.

### ServiceAccount Hardening (Phase 5)

- Dedicated ServiceAccounts per component (not the default SA)
- `automountServiceAccountToken: false` on pods that don't need K8s API access
- Only the autoscaler has a Role/RoleBinding (it needs to patch Deployments)

## Planned Controls (Phase 7+)

- **Trivy/Grype**: Container image vulnerability scanning in CI
- **URL allowlisting**: Configurable list of allowed target domains
- **mTLS**: Encrypted service-to-service communication
- **Pod Security Standards**: Enforce restricted profile via PodSecurity admission
