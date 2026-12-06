# TaskForge Observability & Error Monitoring

## Structured Logging (`structlog`)

TaskForge configures `structlog` in `config/settings/base.py` with ISO-8601 UTC timestamps (`LOG_LEVEL`, `LOG_JSON=true` for structured JSON log lines in production).

Every worker execution log event (`job_succeeded`, `job_execution_failed`, `job_permanent_error`, `job_cancelled`, `unknown_task_handler`, `job_result_serialization_failed`) binds consistent operational metadata:

- `job_id`: Job UUID string
- `task`: Registered task name
- `queue`: Queue name
- `attempt`: 1-based attempt counter
- `worker_id`: Executing worker ID
- `duration_ms`: Attempt execution duration in milliseconds

Sensitive credentials (`Authorization`, `X-API-Key`, cookies, webhook secrets) and raw task payloads are scrubbed and omitted from structured logs and HTTP callback logs.

---

## Sentry Error Monitoring

TaskForge includes opt-in Sentry integration via `sentry-sdk[django]` configured in `backend/forge/observability.py` and initialized automatically when `SENTRY_DSN` is set.

### Environment Variables

| Variable | Default | Description |
| --- | --- | --- |
| `SENTRY_DSN` | `""` (disabled) | Sentry project DSN. When unset or empty, Sentry initialization is skipped. |
| `SENTRY_ENVIRONMENT` | `development` | Environment label attached to Sentry events (e.g. `production`, `staging`). |
| `SENTRY_TRACES_SAMPLE_RATE` | `0.0` | Performance tracing sample rate clamped to `[0.0, 1.0]`. |
| `SENTRY_RELEASE` | unset | Optional release identifier (e.g. git commit SHA). |

### Behavior & Filtering Rules

1. **API errors:** Unhandled Django / DRF API exceptions are captured with `send_default_pii=False`.
2. **Unexpected worker exceptions:** Unhandled exceptions in worker task execution and worker futures are captured with `forge.task`, `forge.queue`, `forge.worker_id` tags and the `forge_job` context (`job_id`, `task`, `queue`, `attempt`, `worker_id`).
3. **Credential scrubbing:** The `before_send` hook recursively replaces keys matching `password`, `secret`, `token`, `api_key`, `authorization`, `cookie`, `private_key`, `key_hash`, `signature`, and `credential` with `"[REDACTED]"`.
4. **Domain exception filtering:** Expected domain failures — specifically `PermanentError` and `JobCancelledError` — are filtered out in both `capture_unexpected_worker_exception` and `before_send` so normal dead-letter transitions and user cancellations never page operators as application bugs.
