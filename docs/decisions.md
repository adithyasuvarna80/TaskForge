# TaskForge Architectural Decision Records (ADRs)

This file records the major technical decisions made for TaskForge, the alternatives considered, and the trade-offs accepted.

---

## ADR-001: PostgreSQL 16 as Both System of Record and Job Queue

- **Decision**: Use PostgreSQL 16 (`psycopg` 3) with `SELECT ... FOR UPDATE SKIP LOCKED` as the sole durable job queue, forbidding SQLite even in tests.
- **Alternatives Considered**: Redis (Celery/RQ/BullMQ), RabbitMQ, or SQLite for local/test runs.
- **Rationale**:
  - Atomic transactional enqueueing (`INSERT ... ON CONFLICT`) alongside application data and immutable `Attempt` audit history eliminates dual-write consistency bugs between a database and an external broker.
  - `SKIP LOCKED` provides safe, high-concurrency row claiming without lock-wait bottlenecks.
  - Testing against SQLite hides PostgreSQL-specific semantics (`SKIP LOCKED`, partial indexes, `ON CONFLICT`, `JSONB`, advisory locks, `LISTEN/NOTIFY`).
- **Trade-offs**: Higher per-job database overhead than in-memory brokers at extreme scale (>10k+ jobs/sec), mitigated with narrow partial indexes, keyset pagination, and batching.

---

## ADR-002: Centralized Engine SQL in `backend/forge/sql.py` and Strict `forge`/`api` Isolation

- **Decision**: Place all claim, heartbeat, acknowledgement, failure, and reaper SQL in `backend/forge/sql.py`, and forbid `forge` from importing `api`.
- **Rationale**:
  - Concentrating concurrency-critical SQL in one audited module makes fencing guards and index alignment straightforward to review and test.
  - Keeping `forge` free of DRF/HTTP dependencies lets workers, schedulers, and embedded threads run cleanly without pulling in web-layer concerns.

---

## ADR-003: Fencing Tokens Using Monotonic `attempts` Predicate

- **Decision**: Every update to a running job (heartbeat, success ack, retryable failure, dead transition, cancellation ack) must include `WHERE id = %s AND state = 'running' AND attempts = %s`.
- **Rationale**:
  - Leases alone do not prevent split-brain writes when a paused worker (`SIGSTOP`, long GC, network stall) wakes up after a second worker has already claimed attempt `N + 1`.
  - Requiring exact `(state, attempts)` equality converts stale writes into harmless zero-row no-ops.

---

## ADR-004: Exponential Backoff with Full Jitter (`base=2s`, `cap=3600s`)

- **Decision**: Compute retry delays as `random(0, min(3600, 2 * 2^attempt))`.
- **Alternatives Considered**: Fixed delay, deterministic exponential backoff without jitter.
- **Rationale**:
  - Deterministic backoff causes synchronized retry waves ("thundering herd") when an external service recovers.
  - Full jitter spreads retries uniformly over the backoff window while bounding worst-case wait time to 1 hour.

---

## ADR-005: Dedicated Direct Connection with `pg_try_advisory_lock` for Cron Leader Election

- **Decision**: Elect a single active cron scheduler using PostgreSQL session-level `pg_try_advisory_lock` on a dedicated non-pooled connection, advancing `next_run_at` in the same transaction as `enqueue()`.
- **Alternatives Considered**: External consensus store (etcd/Consul) or `SELECT FOR UPDATE` polling without leader election.
- **Rationale**:
  - Reuses PostgreSQL without adding operational infrastructure.
  - Automatic lock release on connection loss provides clean failover without manual intervention.
- **Trade-offs**: Incompatible with transaction-mode poolers (e.g., Neon/PgBouncer transaction mode); deployment configuration must use the direct PostgreSQL endpoint.

---

## ADR-006: Dual Execution Modes (`embedded` vs. `distributed`)

- **Decision**: Support `FORGE_MODE=embedded` (in-process worker woken by `threading.Event`, single Uvicorn process) and `FORGE_MODE=distributed` (standalone workers woken by `LISTEN/NOTIFY` + low-frequency delayed-job polling) sharing the same `forge` core.
- **Rationale**:
  - Enables zero-cost / single-container deployment (Render + Neon) for demos and lightweight workloads while preserving a horizontally scalable distributed worker architecture.
- **Trade-offs**: Embedded mode must strictly run with `--workers 1` to avoid duplicate worker threads and in-process event desynchronization.

---

## ADR-007: Dual Authentication (SHA-256 `tf_live_` API Keys + JWT Dashboard Auth)

- **Decision**: Authenticate programmatic producers with `tf_live_`-prefixed API keys stored solely as SHA-256 hashes (shown once at creation), and authenticate dashboard/WebSocket users with Django + `simplejwt` tokens plus a read-only demo role.
- **Rationale**:
  - Separates machine-to-machine queue ingestion from interactive human observability, ensures raw API keys cannot be recovered from a database leak, and lets public demo visitors explore live metrics safely without risking destructive actions.

---

## ADR-008: Soft Timeouts and Cooperative Cancellation in Python Threads

- **Decision**: Execute tasks in a `ThreadPoolExecutor` with soft timeouts and cooperative `ctx.check_cancelled()`, explicitly not attempting to force-kill Python threads.
- **Alternatives Considered**: Spawning a fresh OS process per task or using `ctypes` thread injection.
- **Rationale**:
  - Force-killing threads in CPython corrupts locks, database connections, and interpreter state.
  - Per-task process spawning adds substantial latency/memory overhead for I/O-bound workloads.
- **Trade-offs**: Long CPU-bound handlers that ignore `ctx.check_cancelled()` continue running locally until return, though lease fencing prevents them from corrupting job state once timed out or reaped.

---

## ADR-009: SSRF-Protected Built-In HTTP Callback Task with HMAC-SHA256

- **Decision**: Provide a built-in HTTP webhook task signed with `X-TaskForge-Signature` (HMAC-SHA256) that blocks localhost, private, and link-local IP ranges (including across redirects) and maps 2xx → success, 4xx → `PermanentError`, and 5xx/timeouts → retryable.
- **Rationale**:
  - Enables polyglot applications (Node, Go, Java, Rust) to use TaskForge over HTTP without Python worker code, while preventing TaskForge from being abused as an internal network SSRF proxy.

---

## ADR-010: Angular Standalone Components, Signals, and `bufferTime(250)` Event Batching

- **Decision**: Build the dashboard with Angular standalone components, signals, Angular Material, `ngx-echarts`, centralized `core/api.service.ts`, and RxJS `bufferTime(250)` on `/ws/events`.
- **Rationale**:
  - A 500-job demo burst emits hundreds of state transitions per second; batching WebSocket events in 250ms windows prevents UI thrashing and keeps live charts responsive.
