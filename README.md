# TaskForge

Distributed PostgreSQL-backed background job queue, cron scheduler, and real-time Angular monitoring dashboard with an official Python client SDK.

---

## Overview & Key Features

TaskForge turns PostgreSQL 16 into a durable, crash-safe background job queue without requiring Redis or RabbitMQ:

- **PostgreSQL 16 Queue Engine (`backend/forge/`):** Atomic transactional enqueueing, `SELECT ... FOR UPDATE SKIP LOCKED` claiming, idempotency keys, full-jitter exponential backoff (`2s` base, `3600s` cap), and strict monotonic `(state = 'running' AND attempts = expected_attempt)` fencing guards on every running-job update.
- **Fault Recovery:** Periodic heartbeats, automatic lease expiration reaping, graceful `SIGTERM` drain, soft timeouts, cooperative cancellation (`ctx.check_cancelled()`), and immutable `Attempt` audit history.
- **Dead-Letter Queue (DLQ) & Replay:** Error signature grouping, filtering, individual/bulk replay that preserves previous attempt generations.
- **Delayed Execution & Leader-Elected Cron Scheduler:** `delay_seconds` / UTC `run_at` scheduling plus 5-field UTC cron jobs coordinated via `pg_try_advisory_lock` on a dedicated direct PostgreSQL connection.
- **Built-In HTTP Callback Task (`http_callback`):** SSRF-protected webhook execution blocking localhost/private/link-local destinations across redirects, signed with `X-TaskForge-Signature` (HMAC-SHA256).
- **Dual Execution Modes:**
  - `FORGE_MODE=embedded`: In-process worker woken by `threading.Event` inside a single Uvicorn process for free-tier single-service hosting (Render + Neon).
  - `FORGE_MODE=distributed`: Independent worker/scheduler processes woken via PostgreSQL `LISTEN/NOTIFY`.
- **Real-Time Telemetry & Observability:** Django Channels WebSocket stream (`/ws/events` with JWT subprotocol/header auth), `/api/v1/stats/overview`, Prometheus `/metrics`, `structlog`, and opt-in credential-scrubbed Sentry error monitoring.
- **Angular Control-Plane Dashboard (`dashboard/`):** Standalone Angular 21 + Material M3 SPA with Dark/Light themes, read-only demo login (`Run Demo Burst`), ECharts visualizations batched via RxJS `bufferTime(250)`, Queues, Jobs, Job Detail timelines, DLQ bulk replay, Workers, Cron Schedules, and API Key management.
- **Python Client SDK (`sdk/python/`):** Pip-installable `taskforge_client` typed HTTP wrapper over `httpx`.

---

## Technology Stack

| Layer | Technology |
| --- | --- |
| **Queue & Storage** | PostgreSQL 16 (`psycopg` 3, partial/composite indexes, advisory locks, `LISTEN/NOTIFY`) |
| **API & Control Plane** | Python 3.12, Django 5.1, Django REST Framework, `simplejwt`, Django Channels, Uvicorn, WhiteNoise |
| **Monitoring UI** | Angular 21, Angular Material, Signals, RxJS (`bufferTime`), ECharts |
| **Client SDK** | Python `httpx` (`sdk/python/taskforge_client`) |
| **Observability & Quality** | `structlog`, Prometheus (`prometheus_client`), Sentry SDK, Locust, Ruff, Mypy (`strict`), Pytest, ESLint, Prettier, Vitest |

---

## Architecture & Job State Diagrams

See [docs/architecture.md](docs/architecture.md) for the full system blueprint and ADRs ([docs/decisions.md](docs/decisions.md)).

```mermaid
stateDiagram-v2
    [*] --> queued: enqueue() / retry / replay
    queued --> running: claim_jobs() [SKIP LOCKED]
    queued --> cancelled: cancel_job()
    running --> succeeded: ack_job_succeeded() [fenced]
    running --> queued: ack_job_failed() / timeout / reap [attempts < max_attempts]
    running --> dead: PermanentError or attempts exhausted
    running --> cancelled: ack_job_cancelled() [cancel_requested]
    dead --> queued: replay_job() / DLQ replay [attempts = 0, generation + 1]
```

---

## Deployment & Live Links

- **GitHub Repository:** https://github.com/adithyasuvarna80/TaskForge
- **Deployment Architecture:** Path A (Single-service `FORGE_MODE=embedded` Render API + Neon PostgreSQL 16 + Cloudflare Pages static Angular dashboard) or Path B (`deploy/compose.prod.yml` distributed API + workers + scheduler + internal PostgreSQL 16).
- **Backend API URL:** *(Pending live Render deployment — manifests ready in [deploy/render.yaml](deploy/render.yaml) and [deploy/Dockerfile.prod](deploy/Dockerfile.prod))*
- **Live Dashboard URL:** *(Pending live Cloudflare Pages deployment — SPA fallback & build hook configured in [dashboard/public/_redirects](dashboard/public/_redirects) and `npm run build:pages`)*
- **Demo Login Instructions:** Click **Try Read-Only Live Demo** on `/login` (requires `TASKFORGE_ENABLE_DEMO=true`), then click **Run Demo Burst** in the toolbar to enqueue 500 mixed jobs (success, intentional failures, delayed, and slow tasks). Destructive mutations stay disabled (`403 Forbidden`) for `demo_viewer`.

---

## Local Quickstart (Docker Compose)

1. Copy `.env.example` to `.env`:
   ```bash
   cp .env.example .env
   ```
2. Start PostgreSQL 16 and the ASGI API server:
   ```bash
   docker compose up -d --build
   docker compose exec api python manage.py migrate
   ```
3. *(Optional)* Create an operator user for full write permissions:
   ```bash
   docker compose exec api python manage.py createsuperuser
   ```
4. Start a worker (and optional scheduler) in separate terminals:
   ```bash
   docker compose exec api python manage.py forge_worker --queues default,emails,critical --concurrency 4
   docker compose exec api python manage.py forge_scheduler
   ```
5. Start the Angular dashboard (`http://localhost:4200`):
   ```bash
   cd dashboard
   npm install
   npm start
   ```

---

## API & Python SDK Usage

### REST Endpoints
- Health & Metrics: `GET /healthz`, `GET /readyz`, `GET /metrics`, `GET /api/v1/stats/overview?window=1h`
- Jobs: `GET/POST /api/v1/jobs`, `POST /api/v1/jobs/bulk`, `GET /api/v1/jobs/{id}`, `POST /api/v1/jobs/{id}/retry`, `POST /api/v1/jobs/{id}/cancel`
- Queues & Workers: `GET /api/v1/queues`, `POST /api/v1/queues/{name}/pause`, `POST /api/v1/queues/{name}/resume`, `GET /api/v1/workers`
- DLQ & Schedules: `GET /api/v1/dlq`, `POST /api/v1/dlq/replay`, `GET/POST /api/v1/schedules`, `GET/PATCH/DELETE /api/v1/schedules/{id}`
- Auth & Keys: `POST /api/v1/auth/login`, `POST /api/v1/auth/demo-login`, `POST /api/v1/auth/refresh`, `GET/POST /api/v1/api-keys`, `POST /api/v1/api-keys/{id}/revoke`
- WebSockets: `WS /ws/events` (authenticated via JWT `Authorization: Bearer` header or `taskforge-jwt.<token>` subprotocol)

### Python SDK (`sdk/python/`)

```python
from taskforge_client import TaskForge

with TaskForge(base_url="http://localhost:8000", api_key="tf_live_...") as tf:
    job = tf.enqueue("send_email", {"to": "ops@example.com"}, queue="emails", idempotency_key="welcome-42")
    details = tf.get_job(job.id)
```

---

## Testing, Chaos & Benchmark Results

### Automated Tests
```bash
docker compose exec -T api ruff check . && docker compose exec -T api ruff format --check . && docker compose exec -T api mypy .
docker compose exec -T api pytest -v
cd dashboard && npm run lint && npm run format:check && npm test -- --watch=false && npm run build
```
- **Backend Suite:** `157 passed` (`ruff`, `mypy --strict` across 52 source files, Django unit & PostgreSQL 16 integration tests including 20 concurrent idempotency threads and 16 worker threads processing 10,000 jobs).
- **Python SDK:** `14 passed` (13 unit tests + 1 live API integration test).
- **Angular Dashboard:** `9 files / 15 tests passed`, ESLint/Prettier clean, production bundle `320.05 kB` initial.

### Chaos Tests (`make chaos`)
All 7 fault-injection scenarios passed against PostgreSQL 16 & Docker:
- `SIGKILL` mid-job worker crash → expired lease reaped and completed on attempt 2.
- `SIGSTOP` worker freeze for 60s → recovery worker completed job; resumed stale worker fenced cleanly.
- 30s PostgreSQL pause (`docker compose pause db`) → worker survived outage and resumed job processing after unpause.
- `SIGTERM` graceful worker drain with zero stranded running jobs.
- 3 simultaneous cron schedulers → advisory locks prevented duplicate cron execution.
- 50 concurrent identical idempotency submissions → strictly 1 job created.
- Poison task exhausting `max_attempts` → transitioned cleanly to DLQ (`dead`).

### Measured Benchmarks
Full Locust HTTP + multi-worker benchmark tables and hardware specs are recorded in [docs/benchmarks.md](docs/benchmarks.md):
- **Locust Mixed HTTP Load (`-u 4 -r 2 -t 10s`, 0% failures):** `6.25 req/s` single (`140 ms` median / `235 ms` p99), `1.38 bulk req/s` (`69.0 jobs/s`).
- **Multi-Worker Processing (600 jobs, 4 threads/worker):** `63.7 jobs/s` (1 worker), `96.1 jobs/s` (2 workers), `98.6 jobs/s` (4 workers).
- **Worker Failover Time (`SIGKILL` → lease expiry & completion):** `5.49 s`.

---

## Design Decisions & Known Limitations

- **Decisions:** Documented in [docs/decisions.md](docs/decisions.md) (`ADR-001` through `ADR-010`) and [docs/learning/engineering-notes.md](docs/learning/engineering-notes.md).
- **Limitations:**
  - Soft timeouts mark timed-out attempts and fence stale acks, but Python threads blocking inside CPU/C code are not force-killed mid-flight.
  - `FORGE_MODE=embedded` strictly requires a single Uvicorn process (`--workers 1`).
  - Default rate-limit counters (`LocMemCache`) and WebSocket broadcast (`InMemoryChannelLayer`) are process-local unless backed by shared Redis in multi-replica API deployments.
  - Production scheduler advisory locks require a direct (non-transaction-pooled) PostgreSQL connection.

## Documentation & Checklists

- [Architecture Blueprint](docs/architecture.md) | [ADRs](docs/decisions.md) | [CI/CD Guide](docs/ci.md) | [Observability & Sentry](docs/observability.md) | [Benchmarks](docs/benchmarks.md)
- [Production Env Checklist](deploy/PRODUCTION_CHECKLIST.md) | [Rollback Guide](deploy/ROLLBACK.md) | [Release Checklist](deploy/RELEASE_CHECKLIST.md) | [Deferred Email/Calculation Plan](docs/plans/client-email-and-calculations.md)
