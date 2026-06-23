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
| **Lateral movement** | Compromised pod accesses other services | K8s NetworkPolicies (default-deny) | Phase 5 |
| **Secret exposure** | Database passwords in environment variables visible in pod spec | K8s Secrets with RBAC | Phase 5 |
| **Unauthorized access** | Anyone can create load tests | API key authentication | Phase 5 |
| **Dependency vulnerabilities** | Known CVEs in Python packages or base images | Trivy scanning in CI/CD | Phase 5 |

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
```

## Planned Controls (Phase 5+)

- **API key authentication** with role-based permissions
- **K8s NetworkPolicies**: default-deny ingress/egress, explicit allowlisting
- **K8s Secrets**: Database credentials, API keys (not ConfigMaps)
- **Trivy/Grype**: Container image vulnerability scanning in CI
- **Rate limiting**: Token bucket algorithm via Redis to prevent API abuse
- **Audit logging**: All test creations logged with timestamp, source IP, API key
- **URL allowlisting**: Configurable list of allowed target domains
