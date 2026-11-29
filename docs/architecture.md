# TaskForge Architecture

This document is the authoritative technical blueprint for **TaskForge**—a PostgreSQL-backed distributed background-job queue with a real-time monitoring dashboard and Python SDK. It is written so any engineer can implement and verify the system directly from this specification and `AGENTS.md`.

---

## 1. Overall Architecture and Component Responsibilities

TaskForge uses **PostgreSQL 16** as both the durable system of record and the job queue, **Django 5 + Django REST Framework + Channels (Uvicorn)** as the API and control plane, independent **Python worker/scheduler processes** (or an embedded worker thread in single-process mode), a **Python client SDK**, and an **Angular** monitoring dashboard.

### System Architecture Diagram

```mermaid
flowchart TB
    subgraph Producers["Producers"]
        App["External Applications"]
        SDK["Python SDK (taskforge_client)"]
        Cron["Cron Scheduler (Leader)"]
    end

    subgraph ControlPlane["API & Control Plane (Django 5 + Uvicorn ASGI)"]
        REST["REST API (/api/v1/*, /healthz, /readyz, /metrics)"]
        Auth["Auth & Permissions (API Keys / JWT / Demo Read-Only)"]
        WS["Channels WebSocket (/ws/events)"]
    end

    subgraph Engine["Core Engine (backend/forge — isolated from api)"]
        Enqueue["enqueue.py (INSERT ON CONFLICT)"]
        SQL["sql.py (Claim, Heartbeat, Ack, Fail, Reaper)"]
        Registry["registry.py (@task, JobContext, PermanentError)"]
        Events["events.py (NOTIFY / In-Process Event)"]
        HTTPTask["http_task.py (SSRF-safe HMAC Webhook)"]
    end

    subgraph Workers["Worker Runtime (Distributed or Embedded)"]
        Runner["runner.py (Claim Loop & Capacity Tracking)"]
        Exec["executor.py (ThreadPoolExecutor)"]
        HB["heartbeat.py & shutdown.py (Lease Extension & SIGTERM Drain)"]
    end

    subgraph Storage["Data Layer"]
        PG[("PostgreSQL 16 (psycopg 3)\nforge_* Tables, Indexes, SKIP LOCKED, Advisory Locks")]
    end

    subgraph UI["Monitoring Dashboard (Angular)"]
        APISvc["core/api.service.ts"]
        EventSvc["core/events.service.ts (bufferTime 250ms)"]
        Views["Overview, Queues, Jobs, DLQ, Workers, Schedules, API Keys"]
    end

    App --> REST
    SDK --> REST
    REST --> Auth --> Enqueue
    Enqueue --> SQL
    Enqueue --> Events
    Cron --> Enqueue
    Cron --> PG

    Runner --> SQL
    Runner --> Exec
    Exec --> Registry
    Exec --> HTTPTask
    HB --> SQL
    SQL --> PG

    Events -- "Distributed: NOTIFY / Embedded: Event" --> WS
    Events -- "Wakeup" --> Runner

    Views --> APISvc --> REST
    Views --> EventSvc --> WS
```

### Component Responsibilities

| Component | Path | Responsibility | Isolation / Boundary Rule |
| :--- | :--- | :--- | :--- |
| **Core Queue Engine** | `backend/forge/` | Job enqueueing, centralized atomic SQL, task registry, worker execution, heartbeats, lease reaping, cron leader loop, event bus, and built-in HTTP callback task. | **Must never import from `api`.** All SQL for claim/heartbeat/ack/fail/reaper lives in `backend/forge/sql.py`. |
| **Control Plane API** | `backend/api/` | DRF endpoints, input validation, cursor pagination, API-key & JWT auth, rate limiting, read-only demo enforcement, Prometheus `/metrics`, and `/ws/events` WebSocket consumer. | Delegates queue mutations to `forge`; never embeds raw claim/reap SQL in views. |
| **Demo Tasks** | `backend/demo_tasks/` | Sample tasks (`send_email`, `resize_image`, `flaky`, `slow`) for local verification, load testing, and live dashboard bursts. | Registered via `forge.registry.@task`. |
| **Python SDK** | `sdk/python/taskforge_client/` | Pip-installable client wrapping REST enqueue, bulk enqueue, job lookup, and listing with typed models, timeouts, and structured exceptions. | Communicates strictly over HTTP(S) with `tf_live_` API keys. |
| **Angular Dashboard** | `dashboard/` | Standalone-component SPA using Angular Material, signals, `ngx-echarts`, centralized `api.service.ts`, JWT interceptor/refresh, and WebSocket `bufferTime(250)` batching. | Never hardcodes endpoint URLs in feature components; all HTTP calls go through `core/api.service.ts`. |
| **Load & Chaos Suites** | `loadtest/`, `backend/tests/chaos/` | Locust load benchmarks and Docker-driven failure injection tests. | Runs against real PostgreSQL 16 (never SQLite). |

---

## 2. Job Lifecycle and State Transitions

Every job has a canonical `state` persisted in PostgreSQL. All timestamps (`created_at`, `run_at`, `started_at`, `finished_at`, `lease_expires_at`) are timezone-aware **UTC**.

### Valid Job States

- **`queued`**: Ready for pickup once `run_at <= NOW()` and the target queue is not paused.
- **`running`**: Claimed by a worker with an active lease (`lease_expires_at`) and an incremented `attempts` fencing token.
- **`succeeded`**: Terminal success state; `result` and `finished_at` are recorded.
- **`dead`**: Terminal failure state (Dead-Letter Queue) reached when `attempts >= max_attempts` or `PermanentError` is raised. Can be manually replayed back to `queued`.
- **`cancelled`**: Terminal cancelled state via user cancellation of a queued job or cooperative cancellation of a running job.

### Job State Machine Diagram

```mermaid
stateDiagram-v2
    [*] --> queued : enqueue() / delayed run_at / cron tick

    queued --> running : Worker atomic claim (SKIP LOCKED)\nattempts += 1, lease_expires_at = NOW() + 30s
    queued --> cancelled : Cancel queued job

    running --> succeeded : Handler returns\n[state='running' AND attempts=expected]
    running --> queued : Retryable error or soft timeout (attempts < max_attempts)\nrun_at = NOW() + jitter_backoff
    running --> queued : Lease expired (reaper)\nattempt outcome = 'lost'
    running --> dead : PermanentError OR attempts >= max_attempts\n(or reaper when attempts exhausted)
    running --> cancelled : Worker observes cancel_requested\nvia ctx.check_cancelled()

    dead --> queued : Manual DLQ replay / retry\nattempts reset, new attempt history preserved
```

---

## 3. Database Schema and Indexes

PostgreSQL 16 (via `psycopg` 3) is mandatory in all environments, including tests.

### Entity Overview

1. **`Queue` (`forge_queue`)**
   - `name` (PK / unique string), `paused` (bool, default `False`), `default_max_attempts` (int), `default_timeout_s` (int), `default_priority` (int), `created_at`, `updated_at`.
2. **`Job` (`forge_job`)**
   - `id` (RFC 9562 UUIDv7 primary key; process-local monotonic ordering within a Python process and millisecond-resolution wall-clock ordering across processes/hosts—not globally strict across separate processes; cursor pagination orders monotonically with `(priority DESC, run_at, id)` and API listing uses `id` keyset cursor), `queue` (FK/reference to `Queue`), `task` (str), `payload` (JSONB), `state` (str enum), `priority` (int, default `0`), `run_at` (timestamptz UTC), `attempts` (int, default `0`), `max_attempts` (int), `timeout_s` (int), `idempotency_key` (nullable str), `worker_id` (nullable str), `lease_expires_at` (nullable timestamptz UTC), `last_error` (nullable text), `result` (nullable JSONB), `cancel_requested` (bool, default `False`), `created_at` (timestamptz UTC), `started_at` (nullable timestamptz UTC), `finished_at` (nullable timestamptz UTC).
3. **`Attempt` (`forge_attempt`)**
   - `id` (PK), `job` (FK to `Job`), `attempt_number` (int), `worker_id` (str), `started_at` (timestamptz UTC), `finished_at` (nullable timestamptz UTC), `duration_ms` (nullable int), `outcome` (`running` | `succeeded` | `failed` | `timed_out` | `lost` | `cancelled`), `error` (nullable text), `traceback` (nullable text), `retry_delay_s` (nullable float).
   - Preserved permanently across retries and DLQ replays.
4. **`Worker` (`forge_worker`)**
   - `worker_id` (PK / unique str), `hostname` (str), `pid` (int), `queues` (array/JSONB list), `concurrency` (int), `active_jobs` (int), `status` (`active` | `draining` | `offline`), `last_heartbeat_at` (timestamptz UTC), `started_at` (timestamptz UTC).
5. **`Schedule` (`forge_schedule`)**
   - `id` (PK), `name` (unique str), `cron_expression` (str), `task` (str), `queue` (str), `payload` (JSONB), `enabled` (bool), `last_run_at` (nullable timestamptz UTC), `next_run_at` (timestamptz UTC), `created_at`, `updated_at`.
6. **`APIKey` (`api_apikey` / `forge_api_key`)**
   - `id` (PK), `name` (str), `prefix` (str, e.g., `tf_live_...` short display prefix), `key_hash` (unique str, SHA-256 hex digest of raw key), `revoked_at` (nullable timestamptz UTC), `last_used_at` (nullable timestamptz UTC), `created_at` (timestamptz UTC), `created_by` (FK to Django User, nullable).

### Required Indexes on `Job`

| Index Name | Definition / Columns | Purpose |
| :--- | :--- | :--- |
| **Partial Ready-Job Index** | `(priority DESC, run_at ASC, id ASC) WHERE state = 'queued'` | Makes `SELECT ... FOR UPDATE SKIP LOCKED` claim queries fast regardless of historical completed/dead rows. |
| **Partial Running-Job Lease Index** | `(lease_expires_at ASC) WHERE state = 'running'` | Allows the lease reaper to locate expired leases in O(running jobs) instead of scanning the table. |
| **Unique Idempotency Index** | `UNIQUE (queue, idempotency_key) WHERE idempotency_key IS NOT NULL` | Enforces atomic deduplication per queue via `INSERT ... ON CONFLICT DO NOTHING` while allowing `NULL` keys and identical keys across different queues. |
| **Job State & Creation-Time Index** | `(state, created_at DESC)` | Accelerates dashboard filtering, overview statistics, and DLQ queries. |

---

## 4. Safe Concurrent Job Claiming (`SELECT FOR UPDATE SKIP LOCKED`)

All job claiming is centralized in `backend/forge/sql.py` and executed inside a short database transaction:

```sql
WITH candidate AS (
    SELECT j.id
    FROM forge_job j
    INNER JOIN forge_queue q ON q.name = j.queue
    WHERE j.state = 'queued'
      AND j.run_at <= NOW()
      AND q.paused = FALSE
      AND j.queue = ANY(%s)
    ORDER BY j.priority DESC, j.run_at ASC, j.id ASC
    FOR UPDATE OF j SKIP LOCKED
    LIMIT %s
)
UPDATE forge_job j
SET state = 'running',
    attempts = j.attempts + 1,
    worker_id = %s,
    lease_expires_at = NOW() + (%s * INTERVAL '1 second'),
    started_at = COALESCE(j.started_at, NOW())
FROM candidate c
WHERE j.id = c.id
RETURNING j.*;
```

Key properties:
- **Zero lock contention across workers**: `FOR UPDATE OF j SKIP LOCKED` skips rows already locked by concurrent claim transactions.
- **Paused queue protection**: Joining `forge_queue` ensures paused queues are ignored atomically.
- **Capacity bounding**: `LIMIT %s` equals `max(0, worker_concurrency - active_slot_count)` so a worker never claims more jobs than it has free execution slots.
- **Atomic state transition**: State becomes `running`, `attempts` increments, `worker_id` is stamped, and the 30-second lease is set in one statement.

---

## 5. Worker Execution and Heartbeat Design

Workers live in `backend/forge/worker/`:
- **`registry.py`**: `@task(name, queue=..., max_attempts=..., timeout_s=...)` registers handlers into a central registry, rejects accidental duplicate task names, provides `JobContext` (`job_id`, `attempt`, `logger`, `check_cancelled()`), and defines `PermanentError`.
- **`runner.py`**: Manages the worker lifecycle—registers the worker row, runs the claim loop up to available `ThreadPoolExecutor` capacity, and coordinates idle sleep/wakeup (`LISTEN/NOTIFY` in distributed mode, `threading.Event` in embedded mode).
- **`executor.py`**: Resolves the handler from `registry.py` (recording an immediate failure/dead transition if unknown), records an `Attempt` row, invokes `handler(ctx, payload)`, enforces soft-timeout deadlines, and invokes the fenced acknowledgement or failure SQL.
- **`heartbeat.py`**:
  - **Interval**: Every **10 seconds**.
  - **Default lease**: **30 seconds**.
  - Updates `forge_worker.last_heartbeat_at` and `active_jobs`, and extends `lease_expires_at = NOW() + 30s` **only** for jobs still owned by `(worker_id, state='running', attempts=expected_attempt)`.
- **`shutdown.py`**:
  - On `SIGTERM` / `SIGINT`: stops claiming new jobs, marks the worker `draining`, waits up to **25 seconds** for in-flight threads to finish, safely releases unfinished running jobs back to `queued` (or lets expired leases be reaped), marks worker `offline`, and exits cleanly.

---

## 6. Lease Expiration and Recovery

A dedicated reaper loop (also centralized in `backend/forge/sql.py`, running every **15 seconds**) recovers jobs whose workers crashed, hung, or lost connectivity:

1. Select jobs where `state = 'running' AND lease_expires_at < NOW()` (`FOR UPDATE SKIP LOCKED`).
2. Mark the corresponding active `forge_attempt` row as `outcome = 'lost'` with `finished_at = NOW()`.
3. Evaluate `attempts < max_attempts`:
   - **Recoverable**: Transition job back to `state = 'queued'`, clear `worker_id` and `lease_expires_at`, set `run_at = NOW()` (or calculated backoff), and record the lease-loss reason in `last_error`.
   - **Exhausted**: Transition job to `state = 'dead'`, set `finished_at = NOW()`, clear `worker_id` and `lease_expires_at`.
4. Increment `forge_lease_expirations_total` metric.

---

## 7. Fencing Tokens

Long GC pauses, network partitions, or `SIGSTOP` can freeze a worker past its 30-second lease. When it resumes, another worker may already own attempt `N + 1`.

To prevent zombie writes from corrupting newer attempts, `attempts` acts as a monotonic **fencing token**. Every SQL update on a running job in `backend/forge/sql.py`—including:
- lease heartbeat extension,
- completion acknowledgement (`succeeded`),
- retryable failure rescheduling (`queued`),
- terminal failure (`dead`), and
- cancellation acknowledgement (`cancelled`)

MUST include the predicate:

```sql
WHERE id = %s
  AND state = 'running'
  AND attempts = %s
```

If `rowcount == 0`, the worker knows it lost its lease/ownership, logs a fenced stale-write warning, stops heartbeating that job, and never overwrites `result`, `state`, or `last_error` of the newer attempt.

---

## 8. Retry Strategy and Exponential Backoff with Jitter

When a task raises an unhandled exception (other than `PermanentError`) or exceeds its soft `timeout_s`:
- If `attempts >= max_attempts`, the job transitions to `dead`.
- Otherwise, it transitions back to `queued` with `run_at = NOW() + delay`, where delay uses **exponential backoff with full jitter**:

$$\text{delay} = \text{random}\left(0,\ \min(\text{cap},\ \text{base} \times 2^{\text{attempt}})\right)$$

- **`base`**: `2` seconds.
- **`cap`**: `3600` seconds (1 hour).
- Full jitter spreads retry storms across time instead of creating synchronized thundering herds against downstream dependencies or PostgreSQL.
- Every attempt creates a permanent `forge_attempt` record capturing `attempt_number`, `worker_id`, `started_at`, `finished_at`, `duration_ms`, `outcome`, `error`, `traceback`, and `retry_delay_s`.

---

## 9. Dead-Letter Queue (DLQ) and Replay

Jobs enter `state = 'dead'` when `attempts >= max_attempts`, when `PermanentError` is raised, when an unknown task is encountered, or when a reaper recovers an exhausted job.

- **Inspection**: `GET /api/v1/dlq` supports filtering by `queue`, `task`, and `error`, plus grouped summaries by `(task, error)` and full `Attempt` history via job detail endpoints.
- **Replay**:
  - Single retry: `POST /api/v1/jobs/{id}/retry`
  - Selective or bulk filter replay: `POST /api/v1/dlq/replay`
- **Replay semantics**:
  - Resets `state = 'queued'`, `attempts = 0` (so the job receives a fresh retry budget), `run_at = NOW()`, `finished_at = NULL`, `worker_id = NULL`, `lease_expires_at = NULL`, `cancel_requested = FALSE`, and clears `last_error`.
  - **Never deletes** prior `forge_attempt` rows; historical attempt records remain intact for auditability.

---

## 10. Cron Scheduling and Leader Election

Recurring jobs (`Schedule`) use `croniter` for cron expression validation and next-tick calculation in UTC.

- **Leader election**: Each scheduler instance maintains a **dedicated, non-transaction-pooled** PostgreSQL connection and attempts to acquire a fixed session-level advisory lock via `pg_try_advisory_lock(<LOCK_ID>)`.
- **Execution loop**:
  - Only the lock holder polls for due enabled schedules (`enabled = TRUE AND next_run_at <= NOW()`).
  - Inside one atomic database transaction, it locks due `Schedule` rows (`FOR UPDATE SKIP LOCKED`), calls `enqueue()` to insert the job, sets `last_run_at`, and advances `next_run_at` via `croniter`.
  - Because `enqueue()` and `next_run_at` advancement share a transaction—and only one leader holds the advisory lock—concurrent schedulers will never double-fire a single cron tick.
- **Failover**: If the leader process crashes or loses its DB connection, PostgreSQL automatically releases the session-level advisory lock, allowing a standby scheduler to acquire leadership on its next tick.

---

## 11. API Authentication and Authorization

TaskForge enforces two distinct authentication mechanisms:

1. **Application API Keys (`tf_live_...`)** — for job producers & Python SDK:
   - Generated with `secrets.token_urlsafe` / CSPRNG and prefixed with `tf_live_`.
   - Only the **SHA-256 hash** (`key_hash`) and short display `prefix` are persisted; the raw key is returned **once** upon creation and never logged or retrievable afterward.
   - Custom DRF authentication hashes the presented `Authorization` / `X-API-Key` token, verifies `revoked_at IS NULL`, and updates `last_used_at`.
2. **Dashboard JWT Authentication (`simplejwt`)** — for Angular users:
   - Standard Django users authenticate to receive short-lived JWT access tokens and refresh tokens.
   - WebSocket connections (`/ws/events`) authenticate using the JWT token.
   - **Demo Read-Only Role**: A demo user account allows exploring the dashboard and triggering read-only views (plus curated demo burst action if explicitly permitted), while strictly blocking destructive administrative actions (revoking API keys, deleting schedules, pausing/resuming queues, or mutating arbitrary system state) via DRF permission classes.
3. **Rate Limiting**: DRF throttling protects enqueue, auth, and read endpoints from abuse.

---

## 12. WebSocket Event Architecture

Real-time updates flow through `backend/forge/events.py` and Django Channels (`/ws/events`):

1. **Best-Effort Notification Bus**:
   - `enqueue.py`, workers, and heartbeats publish lightweight JSON events (`job_created`, `job_updated`, `job_completed`, `job_failed`, `worker_heartbeat`) containing IDs, state, queue, and timing metadata—**never** raw API keys or sensitive job payloads.
   - PostgreSQL remains authoritative; if a notification fails or is missed, durability is unaffected.
2. **Transport by Mode**:
   - *Distributed*: `NOTIFY taskforge_events, <json>` in PostgreSQL; the ASGI server runs a `LISTEN` relay pushing messages into the Channels layer.
   - *Embedded*: An in-process listener / `threading.Event` notifies the local worker and dispatches directly into Channels' in-memory layer.
3. **Frontend Batching**:
   - `dashboard/src/app/core/events.service.ts` streams WebSocket messages through RxJS `bufferTime(250)` before updating Angular signals so bursts (e.g., 500 demo jobs) never trigger per-event full rerenders.

---

## 13. Embedded and Distributed Deployment Modes

Configured via `FORGE_MODE`:

| Aspect | `FORGE_MODE=embedded` | `FORGE_MODE=distributed` |
| :--- | :--- | :--- |
| **Process Topology** | Single Uvicorn worker process (`--workers 1`) running ASGI API + background worker/scheduler threads. | Separate API/ASGI processes, one or more standalone `forge_worker` processes, and optional scheduler processes. |
| **Wakeup Mechanism** | In-process `threading.Event` signaled on `enqueue()` + calculated sleep until next delayed job/schedule. | PostgreSQL `LISTEN/NOTIFY` for immediate job wakeups + low-frequency polling for delayed `run_at` jobs. |
| **Channels Layer** | In-memory channel layer (single process). | Redis or PostgreSQL-backed / single-ASGI broadcast layer. |
| **Target Environment** | Free/single-container hosting (e.g., Render + Neon). | Multi-container Docker Compose / horizontally scaled production. |
| **Constraint** | Must run with **1 Uvicorn worker** to avoid duplicate in-process workers/schedulers. | Requires a **direct** (non-transaction-pooled) PostgreSQL connection for `LISTEN` and `pg_try_advisory_lock`. |

---

## 14. Testing Strategy

All database-dependent tests run against **real PostgreSQL 16** (SQLite is strictly prohibited):

1. **Unit Tests (`backend/tests/unit/`, `sdk/python/tests/`)**: Task registry, `JobContext`, exponential backoff/jitter bounds, cron edge cases (month-ends, UTC midnight), SSRF IP validation, HMAC-SHA256 signing, SDK serialization/error handling.
2. **Integration Tests (`backend/tests/integration/`)**: Transactional `enqueue()` with 20-thread concurrency, `SKIP LOCKED` claim correctness across concurrent workers, paused queues, stale acknowledgement fencing, lease reaping, advisory-lock scheduler leader election, API auth/permissions/pagination, WebSocket JWT auth, embedded vs. distributed execution.
3. **Chaos Tests (`backend/tests/chaos/`, `make chaos`)**: Docker-driven fault injection covering `SIGKILL` mid-job, 60s `SIGSTOP`/`SIGCONT` lease-loss fencing, 30s PostgreSQL outage recovery, `SIGTERM` graceful drain, 3 concurrent schedulers, 50 concurrent duplicate submissions, and poison-pill DLQ transitions.
4. **Load Benchmarks (`loadtest/`)**: Locust runs across 1, 2, and 4 workers measuring enqueue RPS, bulk throughput, p50/p99 pickup latency, and failure recovery time (`docs/benchmarks.md`).
5. **CI Quality Gates (`.github/workflows/`)**: `ruff`, `mypy`, `pytest` against PostgreSQL 16 service container, Angular ESLint/Prettier, and Angular production build.

---

## 15. Known Limitations and Deliberate Out-of-Scope Features

1. **Soft Timeouts Only (Python Thread Limits)**: Python threads cannot be safely force-killed mid-execution. Soft timeouts mark the attempt `timed_out`, trigger retries/DLQ according to policy, stop heartbeating, and rely on cooperative `ctx.check_cancelled()`. Hard OS-process isolation per job is deliberately out of scope for v1.
2. **At-Least-Once Execution Semantics**: Crashes after side effects but before database acknowledgement result in job re-execution upon lease expiry. Task handlers should be designed to be idempotent.
3. **Embedded Mode Single-Process Restriction**: `FORGE_MODE=embedded` relies on in-process memory (`threading.Event`, single worker pool) and cannot scale across multiple Uvicorn worker processes.
4. **Advisory Locks & `LISTEN/NOTIFY` Require Direct Connections**: Transaction-mode connection poolers (e.g., PgBouncer transaction pooling) do not preserve session-level locks or `LISTEN` subscriptions; a direct PostgreSQL connection string is required for scheduler/listener connections.
5. **Out-of-Scope Features (v1)**: Multi-step DAG workflows/chaining, per-tenant SaaS billing, custom browser-based code editors, and multi-region active-active database replication.
