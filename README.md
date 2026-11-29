# TaskForge

Distributed PostgreSQL-backed background job queue with a real-time Angular monitoring dashboard and Python SDK.

> **Status:** Phase 1 Walking Skeleton complete (Django 5 + PostgreSQL 16 API, Docker Compose dev stack, Angular Material dashboard, and GitHub Actions CI). See [docs/architecture.md](docs/architecture.md), [docs/decisions.md](docs/decisions.md), [docs/ci.md](docs/ci.md), and [AGENTS.md](AGENTS.md).

## Repository Structure

```text
taskforge/
├── AGENTS.md                        # Permanent engineering rules
├── .agents/                         # Antigravity workspace rules and workflows
├── backend/                         # Django 5 + DRF + Channels API and independent forge engine
│   ├── config/                      # Django settings and ASGI/URL configuration
│   ├── forge/                       # Independent queue engine (SQL, worker, scheduler, events)
│   ├── api/                         # Control-plane REST API, auth, WebSockets, metrics
│   ├── demo_tasks/                  # Sample task handlers
│   └── tests/                       # unit/, integration/, and chaos/ suites (PostgreSQL)
├── sdk/python/taskforge_client/     # Pip-installable Python client SDK
├── dashboard/                       # Angular standalone SPA (Material, signals, ngx-echarts)
├── loadtest/                        # Locust benchmark suite
├── deploy/                          # Production deployment manifests
├── .github/workflows/               # CI/CD pipelines
└── docs/                            # Architecture, ADRs, benchmarks, and learning notes
```
