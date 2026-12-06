"""Centralized PostgreSQL SQL statements for TaskForge.

All atomic claim, heartbeat, acknowledgement, failure, and lease-reaper SQL
belongs in this module. Every update to a running job must enforce the
fencing guard: `state = 'running' AND attempts = expected_attempt`.
"""

from __future__ import annotations

import json
import random
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import structlog
from django.db import connection, transaction

from forge.events import notify_job_available, publish_event
from forge.metrics import (
    record_job_claimed_wait,
    record_job_finished,
    record_lease_expirations,
    update_gauges,
)

logger = structlog.get_logger("forge.sql")

_RETRY_BASE_SECONDS = 2.0
_RETRY_CAP_SECONDS = 3600.0

_CLAIM_JOBS_SQL = """
WITH candidate AS (
    SELECT j.id
    FROM forge_job j
    INNER JOIN forge_queue q ON q.name = j.queue
    WHERE j.state = 'queued'
      AND j.attempts < j.max_attempts
      AND j.run_at <= clock_timestamp()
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
    lease_expires_at = clock_timestamp() + (%s * INTERVAL '1 second'),
    started_at = COALESCE(j.started_at, clock_timestamp())
FROM candidate c
WHERE j.id = c.id
RETURNING
    j.id,
    j.queue,
    j.task,
    j.payload,
    j.state,
    j.priority,
    j.run_at,
    j.attempts,
    j.max_attempts,
    j.timeout_s,
    j.worker_id,
    j.lease_expires_at,
    j.cancel_requested,
    j.created_at,
    j.started_at,
    j.replay_count;
"""

_INSERT_ATTEMPT_SQL = """
INSERT INTO forge_attempt (
    job_id,
    generation,
    attempt_number,
    worker_id,
    started_at,
    outcome
)
VALUES (%s, %s, %s, %s, clock_timestamp(), 'running');
"""

_ACK_SUCCEEDED_JOB_SQL = """
UPDATE forge_job
SET state = 'succeeded',
    result = %s::jsonb,
    finished_at = clock_timestamp(),
    worker_id = NULL,
    lease_expires_at = NULL,
    last_error = NULL
WHERE id = %s
  AND state = 'running'
  AND attempts = %s
RETURNING queue, task;
"""

_ACK_SUCCEEDED_ATTEMPT_SQL = """
UPDATE forge_attempt
SET outcome = 'succeeded',
    finished_at = clock_timestamp(),
    duration_ms = GREATEST(
        0,
        FLOOR(EXTRACT(EPOCH FROM (clock_timestamp() - started_at)) * 1000)::integer
    )
WHERE job_id = %s
  AND attempt_number = %s
  AND outcome = 'running'
RETURNING duration_ms;
"""

_ACK_FAILED_JOB_SQL = """
UPDATE forge_job
SET state = CASE
        WHEN %s OR attempts >= max_attempts THEN 'dead'
        ELSE 'queued'
    END,
    run_at = CASE
        WHEN %s OR attempts >= max_attempts THEN run_at
        ELSE clock_timestamp() + (%s * INTERVAL '1 second')
    END,
    finished_at = CASE
        WHEN %s OR attempts >= max_attempts THEN clock_timestamp()
        ELSE finished_at
    END,
    worker_id = NULL,
    lease_expires_at = NULL,
    last_error = %s
WHERE id = %s
  AND state = 'running'
  AND attempts = %s
RETURNING state, queue, task, run_at;
"""

_ACK_FAILED_ATTEMPT_SQL = """
UPDATE forge_attempt
SET outcome = 'failed',
    finished_at = clock_timestamp(),
    duration_ms = GREATEST(
        0,
        FLOOR(EXTRACT(EPOCH FROM (clock_timestamp() - started_at)) * 1000)::integer
    ),
    error = %s,
    traceback = %s,
    retry_delay_s = %s
WHERE job_id = %s
  AND attempt_number = %s
  AND outcome = 'running'
RETURNING duration_ms;
"""

_ACK_CANCELLED_JOB_SQL = """
UPDATE forge_job
SET state = 'cancelled',
    finished_at = clock_timestamp(),
    worker_id = NULL,
    lease_expires_at = NULL
WHERE id = %s
  AND state = 'running'
  AND attempts = %s
RETURNING queue, task;
"""

_ACK_CANCELLED_ATTEMPT_SQL = """
UPDATE forge_attempt
SET outcome = 'cancelled',
    finished_at = clock_timestamp(),
    duration_ms = GREATEST(
        0,
        FLOOR(EXTRACT(EPOCH FROM (clock_timestamp() - started_at)) * 1000)::integer
    )
WHERE job_id = %s
  AND attempt_number = %s
  AND outcome = 'running'
RETURNING duration_ms;
"""

_IS_CANCEL_REQUESTED_SQL = """
SELECT cancel_requested
FROM forge_job
WHERE id = %s;
"""

_ACK_TIMED_OUT_JOB_SQL = """
UPDATE forge_job
SET state = CASE
        WHEN attempts >= max_attempts THEN 'dead'
        ELSE 'queued'
    END,
    run_at = CASE
        WHEN attempts >= max_attempts THEN run_at
        ELSE clock_timestamp() + (%s * INTERVAL '1 second')
    END,
    finished_at = CASE
        WHEN attempts >= max_attempts THEN clock_timestamp()
        ELSE finished_at
    END,
    worker_id = NULL,
    lease_expires_at = NULL,
    last_error = %s
WHERE id = %s
  AND state = 'running'
  AND attempts = %s
RETURNING state, run_at, queue, task;
"""

_ACK_TIMED_OUT_ATTEMPT_SQL = """
UPDATE forge_attempt
SET outcome = 'timed_out',
    finished_at = clock_timestamp(),
    duration_ms = GREATEST(
        0,
        FLOOR(EXTRACT(EPOCH FROM (clock_timestamp() - started_at)) * 1000)::integer
    ),
    error = %s,
    retry_delay_s = %s
WHERE job_id = %s
  AND attempt_number = %s
  AND outcome = 'running'
RETURNING duration_ms;
"""

_LOCK_JOB_STATE_SQL = """
SELECT state, queue, task
FROM forge_job
WHERE id = %s
FOR UPDATE;
"""

_CANCEL_QUEUED_JOB_SQL = """
UPDATE forge_job
SET state = 'cancelled',
    cancel_requested = TRUE,
    finished_at = clock_timestamp(),
    worker_id = NULL,
    lease_expires_at = NULL
WHERE id = %s
  AND state = 'queued';
"""

_REQUEST_RUNNING_CANCEL_SQL = """
UPDATE forge_job
SET cancel_requested = TRUE
WHERE id = %s
  AND state = 'running';
"""

_REPLAY_JOB_SQL = """
UPDATE forge_job
SET state = 'queued',
    attempts = 0,
    replay_count = replay_count + 1,
    run_at = clock_timestamp(),
    last_error = NULL,
    result = NULL,
    worker_id = NULL,
    lease_expires_at = NULL,
    started_at = NULL,
    finished_at = NULL,
    cancel_requested = FALSE
WHERE id = %s
  AND state = 'dead'
RETURNING queue, run_at;
"""

_REPLAY_DEAD_JOBS_FILTERED_SQL = """
WITH target AS (
    SELECT j.id
    FROM forge_job j
    WHERE j.state = 'dead'
      AND (%s::uuid[] IS NULL OR j.id = ANY(%s::uuid[]))
      AND (%s::text IS NULL OR j.queue = %s)
      AND (%s::text IS NULL OR j.task = %s)
      AND (%s::text IS NULL OR j.last_error ILIKE %s ESCAPE '\\')
    ORDER BY j.id ASC
    FOR UPDATE OF j SKIP LOCKED
    LIMIT %s
)
UPDATE forge_job j
SET state = 'queued',
    attempts = 0,
    replay_count = j.replay_count + 1,
    run_at = clock_timestamp(),
    last_error = NULL,
    result = NULL,
    worker_id = NULL,
    lease_expires_at = NULL,
    started_at = NULL,
    finished_at = NULL,
    cancel_requested = FALSE
FROM target t
WHERE j.id = t.id
RETURNING j.id, j.queue, j.run_at;
"""

_CLAIM_DUE_SCHEDULES_SQL = """
SELECT
    id,
    name,
    cron_expression,
    task,
    queue,
    payload,
    last_run_at,
    next_run_at
FROM forge_schedule
WHERE enabled = TRUE
  AND next_run_at <= %s
ORDER BY next_run_at ASC, id ASC
FOR UPDATE OF forge_schedule SKIP LOCKED
LIMIT %s;
"""

_ADVANCE_SCHEDULE_SQL = """
UPDATE forge_schedule
SET last_run_at = %s,
    next_run_at = %s,
    updated_at = %s
WHERE id = %s
  AND next_run_at = %s;
"""

_NEXT_QUEUED_RUN_AT_SQL = """
SELECT MIN(run_at)
FROM forge_job
WHERE state = 'queued'
  AND run_at > clock_timestamp();
"""

_NEXT_SCHEDULE_RUN_AT_SQL = """
SELECT MIN(next_run_at)
FROM forge_schedule
WHERE enabled = TRUE;
"""

_REGISTER_WORKER_SQL = """
INSERT INTO forge_worker (
    worker_id,
    hostname,
    pid,
    queues,
    concurrency,
    active_jobs,
    status,
    last_heartbeat_at,
    started_at
)
VALUES (
    %s,
    %s,
    %s,
    %s::varchar(128)[],
    %s,
    0,
    'active',
    clock_timestamp(),
    clock_timestamp()
)
ON CONFLICT (worker_id) DO UPDATE
SET hostname = EXCLUDED.hostname,
    pid = EXCLUDED.pid,
    queues = EXCLUDED.queues,
    concurrency = EXCLUDED.concurrency,
    active_jobs = 0,
    status = 'active',
    last_heartbeat_at = clock_timestamp(),
    started_at = clock_timestamp();
"""

_UPDATE_WORKER_HEARTBEAT_SQL = """
UPDATE forge_worker
SET last_heartbeat_at = clock_timestamp(),
    active_jobs = LEAST(concurrency, GREATEST(0, %s)),
    status = COALESCE(%s, status)
WHERE worker_id = %s;
"""

_SET_WORKER_STATUS_SQL = """
UPDATE forge_worker
SET status = %s,
    active_jobs = CASE WHEN %s = 'offline' THEN 0 ELSE active_jobs END,
    last_heartbeat_at = clock_timestamp()
WHERE worker_id = %s;
"""

_EXTEND_JOB_LEASE_SQL = """
UPDATE forge_job
SET lease_expires_at = clock_timestamp() + (%s * INTERVAL '1 second')
WHERE id = %s
  AND state = 'running'
  AND attempts = %s
  AND worker_id = %s
  AND lease_expires_at IS NOT NULL
  AND lease_expires_at >= clock_timestamp();
"""

_EXTEND_WORKER_JOB_LEASES_SQL = """
UPDATE forge_job j
SET lease_expires_at = clock_timestamp() + (%s * INTERVAL '1 second')
FROM UNNEST(%s::uuid[], %s::integer[]) AS v(job_id, expected_attempt)
WHERE j.id = v.job_id
  AND j.state = 'running'
  AND j.attempts = v.expected_attempt
  AND j.worker_id = %s
  AND j.lease_expires_at IS NOT NULL
  AND j.lease_expires_at >= clock_timestamp()
RETURNING j.id;
"""

_RELEASE_JOB_ON_SHUTDOWN_SQL = """
UPDATE forge_job
SET state = CASE
        WHEN attempts >= max_attempts THEN 'dead'
        ELSE 'queued'
    END,
    run_at = CASE
        WHEN attempts >= max_attempts THEN run_at
        ELSE clock_timestamp()
    END,
    finished_at = CASE
        WHEN attempts >= max_attempts THEN clock_timestamp()
        ELSE finished_at
    END,
    worker_id = NULL,
    lease_expires_at = NULL,
    last_error = %s
WHERE id = %s
  AND state = 'running'
  AND attempts = %s
  AND worker_id = %s
RETURNING state;
"""

_MARK_ATTEMPT_LOST_SQL = """
UPDATE forge_attempt
SET outcome = 'lost',
    finished_at = clock_timestamp(),
    duration_ms = GREATEST(
        0,
        FLOOR(EXTRACT(EPOCH FROM (clock_timestamp() - started_at)) * 1000)::integer
    ),
    error = %s
WHERE job_id = %s
  AND attempt_number = %s
  AND outcome = 'running';
"""

_SELECT_EXPIRED_LEASES_SQL = """
SELECT id, attempts
FROM forge_job
WHERE state = 'running'
  AND lease_expires_at < clock_timestamp()
ORDER BY lease_expires_at ASC, id ASC
FOR UPDATE OF forge_job SKIP LOCKED
LIMIT %s;
"""

_REAP_EXPIRED_JOBS_SQL = """
UPDATE forge_job j
SET state = CASE
        WHEN j.attempts >= j.max_attempts THEN 'dead'
        ELSE 'queued'
    END,
    run_at = CASE
        WHEN j.attempts >= j.max_attempts THEN j.run_at
        ELSE clock_timestamp()
    END,
    finished_at = CASE
        WHEN j.attempts >= j.max_attempts THEN clock_timestamp()
        ELSE j.finished_at
    END,
    worker_id = NULL,
    lease_expires_at = NULL,
    last_error = CASE
        WHEN j.attempts >= j.max_attempts THEN 'lease expired; max attempts exhausted'
        ELSE 'lease expired'
    END
FROM UNNEST(%s::uuid[], %s::integer[]) AS v(job_id, expected_attempt)
WHERE j.id = v.job_id
  AND j.state = 'running'
  AND j.attempts = v.expected_attempt
RETURNING j.id, j.attempts, j.state, j.queue, j.task;
"""

_MARK_REAPED_ATTEMPTS_LOST_SQL = """
UPDATE forge_attempt a
SET outcome = 'lost',
    finished_at = clock_timestamp(),
    duration_ms = GREATEST(
        0,
        FLOOR(EXTRACT(EPOCH FROM (clock_timestamp() - a.started_at)) * 1000)::integer
    ),
    error = 'lease expired'
FROM UNNEST(%s::uuid[], %s::integer[]) AS v(job_id, attempt_number)
WHERE a.job_id = v.job_id
  AND a.attempt_number = v.attempt_number
  AND a.outcome = 'running';
"""


@dataclass(frozen=True, slots=True)
class ClaimedJob:
    """In-memory representation of a job atomically claimed by a worker."""

    id: UUID
    queue: str
    task: str
    payload: dict[str, Any]
    state: str
    priority: int
    run_at: datetime
    attempts: int
    max_attempts: int
    timeout_s: int
    worker_id: str
    lease_expires_at: datetime
    cancel_requested: bool
    created_at: datetime
    started_at: datetime
    replay_count: int = 0


def _validate_claim_inputs(
    queues: Sequence[str],
    worker_id: str,
    limit: int,
    lease_s: int,
) -> tuple[list[str], str]:
    if not isinstance(worker_id, str) or not worker_id.strip():
        raise ValueError("worker_id must be a non-empty string.")
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
        raise ValueError("limit must be an integer >= 0.")
    if isinstance(lease_s, bool) or not isinstance(lease_s, int) or lease_s < 1:
        raise ValueError("lease_s must be an integer >= 1.")

    normalized_queues: list[str] = []
    for q in queues:
        if not isinstance(q, str) or not q.strip():
            raise ValueError("Each subscribed queue name must be a non-empty string.")
        normalized_queues.append(q.strip())

    return normalized_queues, worker_id.strip()


def _row_to_claimed_job(row: tuple[Any, ...]) -> ClaimedJob:
    raw_payload = row[3]
    payload: dict[str, Any]
    if isinstance(raw_payload, str):
        payload = json.loads(raw_payload)
    elif isinstance(raw_payload, dict):
        payload = raw_payload
    else:
        payload = {}

    return ClaimedJob(
        id=row[0],
        queue=row[1],
        task=row[2],
        payload=payload,
        state=row[4],
        priority=row[5],
        run_at=row[6],
        attempts=row[7],
        max_attempts=row[8],
        timeout_s=row[9],
        worker_id=row[10],
        lease_expires_at=row[11],
        cancel_requested=row[12],
        created_at=row[13],
        started_at=row[14],
        replay_count=int(row[15]),
    )


def claim_jobs(
    queues: Sequence[str],
    worker_id: str,
    limit: int,
    *,
    lease_s: int = 30,
) -> list[ClaimedJob]:
    """Atomically claim up to ``limit`` due jobs from unpaused subscribed queues.

    Uses PostgreSQL ``SELECT ... FOR UPDATE OF j SKIP LOCKED`` so concurrent
    workers never claim the same job or block on each other's locked rows.
    Claiming and ``forge_attempt`` creation execute in a single transaction.
    """
    normalized_queues, normalized_worker_id = _validate_claim_inputs(
        queues,
        worker_id,
        limit,
        lease_s,
    )
    if limit == 0 or not normalized_queues:
        return []

    with transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute(
                _CLAIM_JOBS_SQL,
                (normalized_queues, limit, normalized_worker_id, lease_s),
            )
            rows = cursor.fetchall()

        if not rows:
            return []

        claimed = [_row_to_claimed_job(row) for row in rows]
        claimed.sort(key=lambda item: (-item.priority, item.run_at, item.id))

        attempt_params = [
            (item.id, item.replay_count, item.attempts, normalized_worker_id) for item in claimed
        ]
        with connection.cursor() as cursor:
            cursor.executemany(_INSERT_ATTEMPT_SQL, attempt_params)

        for item in claimed:
            claimed_at = item.lease_expires_at - timedelta(seconds=lease_s)
            wait_s = max(0.0, (claimed_at - item.run_at).total_seconds())
            record_job_claimed_wait(item.queue, item.task, wait_s)
            publish_event(
                "job_updated",
                {
                    "job_id": str(item.id),
                    "queue": item.queue,
                    "task": item.task,
                    "state": item.state,
                    "attempt": item.attempts,
                    "worker_id": item.worker_id,
                },
            )

    return claimed


def _validate_expected_attempt(expected_attempt: int) -> int:
    if isinstance(expected_attempt, bool) or not isinstance(expected_attempt, int):
        raise ValueError("expected_attempt must be an integer >= 1.")
    if expected_attempt < 1:
        raise ValueError("expected_attempt must be an integer >= 1.")
    return expected_attempt


def compute_retry_delay_s(
    attempt: int,
    *,
    base_s: float = _RETRY_BASE_SECONDS,
    cap_s: float = _RETRY_CAP_SECONDS,
    rng: Callable[[float, float], float] | None = None,
) -> float:
    """Compute exponential backoff with full jitter:
    ``random(0, min(cap, base * 2^(attempt - 1)))``.
    """
    if isinstance(attempt, bool) or not isinstance(attempt, int) or attempt < 1:
        raise ValueError("attempt must be an integer >= 1.")
    if base_s <= 0 or cap_s <= 0:
        raise ValueError("base_s and cap_s must be positive.")

    exponent = min(attempt - 1, 60)
    ceiling = min(cap_s, base_s * (2**exponent))
    sampler = rng if rng is not None else random.uniform
    return float(sampler(0.0, ceiling))  # noqa: S311


def ack_job_succeeded(
    job_id: UUID,
    expected_attempt: int,
    *,
    result: Any = None,
) -> bool:
    """Atomically acknowledge successful job completion under the fencing guard.

    Returns ``True`` if the running attempt was acknowledged, or ``False`` if fenced.
    """
    attempt_num = _validate_expected_attempt(expected_attempt)
    serialized_result = None if result is None else json.dumps(result, allow_nan=False)

    with transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute(
                _ACK_SUCCEEDED_JOB_SQL,
                (serialized_result, job_id, attempt_num),
            )
            job_row = cursor.fetchone()
            if job_row is None:
                logger.warning(
                    "fenced_stale_ack",
                    action="succeeded",
                    job_id=str(job_id),
                    expected_attempt=attempt_num,
                )
                return False

            queue_name, task_name = str(job_row[0]), str(job_row[1])
            cursor.execute(
                _ACK_SUCCEEDED_ATTEMPT_SQL,
                (job_id, attempt_num),
            )
            att_row = cursor.fetchone()
            duration_s = (int(att_row[0]) / 1000.0) if att_row and att_row[0] is not None else 0.0

        record_job_finished(queue_name, task_name, "succeeded", duration_s)
        publish_event(
            "job_completed",
            {
                "job_id": str(job_id),
                "queue": queue_name,
                "task": task_name,
                "state": "succeeded",
                "attempt": attempt_num,
            },
        )

    return True


def ack_job_failed(
    job_id: UUID,
    expected_attempt: int,
    *,
    error: str,
    traceback_text: str | None = None,
    permanent: bool = False,
    retry_delay_s: float | None = None,
) -> str:
    """Atomically record a job failure (retry to ``queued`` or terminal ``dead``).

    Returns the resulting job state (``'queued'`` or ``'dead'``), or ``'fenced'``
    if the fencing guard did not match.
    """
    attempt_num = _validate_expected_attempt(expected_attempt)
    if retry_delay_s is not None and retry_delay_s < 0:
        raise ValueError("retry_delay_s must be non-negative.")

    delay_s = (
        0.0
        if permanent
        else (
            float(retry_delay_s)
            if retry_delay_s is not None
            else compute_retry_delay_s(attempt_num)
        )
    )

    with transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute(
                _ACK_FAILED_JOB_SQL,
                (
                    permanent,
                    permanent,
                    delay_s,
                    permanent,
                    error,
                    job_id,
                    attempt_num,
                ),
            )
            row = cursor.fetchone()
            if row is None:
                logger.warning(
                    "fenced_stale_ack",
                    action="failed",
                    job_id=str(job_id),
                    expected_attempt=attempt_num,
                )
                return "fenced"

            new_state = str(row[0])
            queue_name = str(row[1])
            task_name = str(row[2])
            next_run_at: datetime = row[3]
            recorded_delay = None if new_state == "dead" else delay_s
            cursor.execute(
                _ACK_FAILED_ATTEMPT_SQL,
                (
                    error,
                    traceback_text,
                    recorded_delay,
                    job_id,
                    attempt_num,
                ),
            )
            att_row = cursor.fetchone()
            duration_s = (int(att_row[0]) / 1000.0) if att_row and att_row[0] is not None else 0.0

        outcome_label = "dead" if new_state == "dead" else "failed"
        record_job_finished(queue_name, task_name, outcome_label, duration_s)
        if new_state == "queued":
            notify_job_available(job_id, queue_name, next_run_at)
        publish_event(
            "job_failed",
            {
                "job_id": str(job_id),
                "queue": queue_name,
                "task": task_name,
                "state": new_state,
                "attempt": attempt_num,
                "error": error,
            },
        )

    return new_state


def ack_job_cancelled(job_id: UUID, expected_attempt: int) -> bool:
    """Atomically acknowledge cooperative cancellation under the fencing guard."""
    attempt_num = _validate_expected_attempt(expected_attempt)

    with transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute(_ACK_CANCELLED_JOB_SQL, (job_id, attempt_num))
            job_row = cursor.fetchone()
            if job_row is None:
                logger.warning(
                    "fenced_stale_ack",
                    action="cancelled",
                    job_id=str(job_id),
                    expected_attempt=attempt_num,
                )
                return False

            queue_name, task_name = str(job_row[0]), str(job_row[1])
            cursor.execute(_ACK_CANCELLED_ATTEMPT_SQL, (job_id, attempt_num))
            att_row = cursor.fetchone()
            duration_s = (int(att_row[0]) / 1000.0) if att_row and att_row[0] is not None else 0.0

        record_job_finished(queue_name, task_name, "cancelled", duration_s)
        publish_event(
            "job_updated",
            {
                "job_id": str(job_id),
                "queue": queue_name,
                "task": task_name,
                "state": "cancelled",
                "attempt": attempt_num,
            },
        )

    return True


def is_job_cancel_requested(job_id: UUID) -> bool:
    """Return whether ``cancel_requested`` is currently set on the job row."""
    with connection.cursor() as cursor:
        cursor.execute(_IS_CANCEL_REQUESTED_SQL, (job_id,))
        row = cursor.fetchone()
    return bool(row and row[0])


_VALID_WORKER_STATUSES = frozenset({"active", "draining", "offline"})


@dataclass(frozen=True, slots=True)
class ReapResult:
    """Summary of expired job leases recovered by ``reap_expired_leases``."""

    requeued_ids: list[UUID]
    dead_ids: list[UUID]
    total_reaped: int


def _validate_worker_id(worker_id: str) -> str:
    if not isinstance(worker_id, str) or not worker_id.strip():
        raise ValueError("worker_id must be a non-empty string.")
    return worker_id.strip()


def _validate_lease_s(lease_s: int) -> int:
    if isinstance(lease_s, bool) or not isinstance(lease_s, int) or lease_s < 1:
        raise ValueError("lease_s must be an integer >= 1.")
    return lease_s


def register_worker(
    worker_id: str,
    *,
    hostname: str,
    pid: int,
    queues: Sequence[str],
    concurrency: int,
) -> None:
    """Register or refresh a worker record in ``forge_worker`` with active status."""
    normalized_worker_id = _validate_worker_id(worker_id)
    if not isinstance(hostname, str) or not hostname.strip():
        raise ValueError("hostname must be a non-empty string.")
    if isinstance(pid, bool) or not isinstance(pid, int) or pid < 1:
        raise ValueError("pid must be an integer >= 1.")
    if isinstance(concurrency, bool) or not isinstance(concurrency, int) or concurrency < 1:
        raise ValueError("concurrency must be an integer >= 1.")
    normalized_queues = [q.strip() for q in queues if isinstance(q, str) and q.strip()]
    if not normalized_queues:
        raise ValueError("queues must contain at least one non-empty queue name.")

    with transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute(
                _REGISTER_WORKER_SQL,
                (
                    normalized_worker_id,
                    hostname.strip(),
                    pid,
                    normalized_queues,
                    concurrency,
                ),
            )
        publish_event(
            "worker_heartbeat",
            {
                "worker_id": normalized_worker_id,
                "status": "active",
                "active_jobs": 0,
            },
        )


def update_worker_heartbeat(
    worker_id: str,
    *,
    active_jobs: int,
    status: str | None = None,
) -> bool:
    """Update worker heartbeat timestamp, active job count, and optional status."""
    normalized_worker_id = _validate_worker_id(worker_id)
    if isinstance(active_jobs, bool) or not isinstance(active_jobs, int) or active_jobs < 0:
        raise ValueError("active_jobs must be an integer >= 0.")
    if status is not None and status not in _VALID_WORKER_STATUSES:
        raise ValueError(f"status must be one of {sorted(_VALID_WORKER_STATUSES)}.")

    with transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute(
                _UPDATE_WORKER_HEARTBEAT_SQL,
                (active_jobs, status, normalized_worker_id),
            )
            updated = bool(cursor.rowcount > 0)
        if updated:
            publish_event(
                "worker_heartbeat",
                {
                    "worker_id": normalized_worker_id,
                    "status": status or "active",
                    "active_jobs": active_jobs,
                },
            )
            return True
    return False


def set_worker_status(worker_id: str, status: str) -> bool:
    """Update a worker's operational status (``active``, ``draining``, or ``offline``)."""
    normalized_worker_id = _validate_worker_id(worker_id)
    if status not in _VALID_WORKER_STATUSES:
        raise ValueError(f"status must be one of {sorted(_VALID_WORKER_STATUSES)}.")

    with transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute(
                _SET_WORKER_STATUS_SQL,
                (status, status, normalized_worker_id),
            )
            updated = bool(cursor.rowcount > 0)
        if updated:
            publish_event(
                "worker_heartbeat",
                {
                    "worker_id": normalized_worker_id,
                    "status": status,
                },
            )
            return True
    return False


def extend_job_lease(
    job_id: UUID,
    expected_attempt: int,
    worker_id: str,
    *,
    lease_s: int = 30,
) -> bool:
    """Extend a running job's lease only if owned by ``(worker_id, expected_attempt)``."""
    attempt_num = _validate_expected_attempt(expected_attempt)
    normalized_worker_id = _validate_worker_id(worker_id)
    validated_lease_s = _validate_lease_s(lease_s)

    with transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute(
                _EXTEND_JOB_LEASE_SQL,
                (validated_lease_s, job_id, attempt_num, normalized_worker_id),
            )
            if cursor.rowcount == 0:
                logger.warning(
                    "fenced_stale_heartbeat",
                    job_id=str(job_id),
                    expected_attempt=attempt_num,
                    worker_id=normalized_worker_id,
                )
                return False
    return True


def extend_worker_job_leases(
    worker_id: str,
    job_attempts: Sequence[tuple[UUID, int]],
    *,
    lease_s: int = 30,
) -> set[UUID]:
    """Batch-extend leases for active jobs still owned by ``(worker_id, expected_attempt)``.

    Returns the set of job UUIDs whose leases were successfully extended.
    """
    normalized_worker_id = _validate_worker_id(worker_id)
    validated_lease_s = _validate_lease_s(lease_s)
    if not job_attempts:
        return set()

    job_ids: list[UUID] = []
    attempts: list[int] = []
    for job_id, attempt in job_attempts:
        job_ids.append(job_id)
        attempts.append(_validate_expected_attempt(attempt))

    with transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute(
                _EXTEND_WORKER_JOB_LEASES_SQL,
                (validated_lease_s, job_ids, attempts, normalized_worker_id),
            )
            renewed = {row[0] for row in cursor.fetchall()}

    if len(renewed) < len(job_ids):
        for job_id, attempt in zip(job_ids, attempts, strict=True):
            if job_id not in renewed:
                logger.warning(
                    "fenced_stale_heartbeat",
                    job_id=str(job_id),
                    expected_attempt=attempt,
                    worker_id=normalized_worker_id,
                )
    return renewed


def release_job_on_shutdown(
    job_id: UUID,
    expected_attempt: int,
    worker_id: str,
    *,
    reason: str = "worker_shutdown",
) -> str:
    """Safely release an unfinished running job during graceful worker shutdown.

    Enforces ``state = 'running' AND attempts = expected_attempt AND worker_id = %s``.
    Returns ``'queued'``, ``'dead'``, or ``'fenced'``.
    """
    attempt_num = _validate_expected_attempt(expected_attempt)
    normalized_worker_id = _validate_worker_id(worker_id)

    with transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute(
                _RELEASE_JOB_ON_SHUTDOWN_SQL,
                (reason, job_id, attempt_num, normalized_worker_id),
            )
            row = cursor.fetchone()
            if row is None:
                logger.warning(
                    "fenced_stale_shutdown_release",
                    job_id=str(job_id),
                    expected_attempt=attempt_num,
                    worker_id=normalized_worker_id,
                )
                return "fenced"

            new_state = str(row[0])
            cursor.execute(
                _MARK_ATTEMPT_LOST_SQL,
                (reason, job_id, attempt_num),
            )

    return new_state


def reap_expired_leases(*, limit: int = 100) -> ReapResult:
    """Recover expired running leases under ``FOR UPDATE SKIP LOCKED``.

    Recoverable jobs (``attempts < max_attempts``) return to ``queued``;
    exhausted jobs transition to ``dead``. Corresponding running attempts
    are marked ``lost`` in the same transaction.
    """
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
        raise ValueError("limit must be an integer >= 1.")

    with transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute(_SELECT_EXPIRED_LEASES_SQL, (limit,))
            expired_rows = cursor.fetchall()
            if not expired_rows:
                return ReapResult(requeued_ids=[], dead_ids=[], total_reaped=0)

            job_ids = [row[0] for row in expired_rows]
            attempts = [int(row[1]) for row in expired_rows]

            cursor.execute(_REAP_EXPIRED_JOBS_SQL, (job_ids, attempts))
            updated_rows = cursor.fetchall()
            if not updated_rows:
                return ReapResult(requeued_ids=[], dead_ids=[], total_reaped=0)

            reaped_job_ids: list[UUID] = []
            reaped_attempts: list[int] = []
            requeued_ids: list[UUID] = []
            dead_ids: list[UUID] = []
            reaped_meta: list[tuple[UUID, int, str, str, str]] = []

            for job_id, attempt_num, new_state, queue_name, task_name in updated_rows:
                attempt_int = int(attempt_num)
                state_str = str(new_state)
                q_str = str(queue_name)
                t_str = str(task_name)
                reaped_job_ids.append(job_id)
                reaped_attempts.append(attempt_int)
                reaped_meta.append((job_id, attempt_int, state_str, q_str, t_str))
                if state_str == "dead":
                    dead_ids.append(job_id)
                else:
                    requeued_ids.append(job_id)

            cursor.execute(
                _MARK_REAPED_ATTEMPTS_LOST_SQL,
                (reaped_job_ids, reaped_attempts),
            )

        record_lease_expirations(len(reaped_job_ids))
        for job_id, attempt_int, state_str, q_str, t_str in reaped_meta:
            record_job_finished(q_str, t_str, "lost")
            if state_str == "dead":
                publish_event(
                    "job_failed",
                    {
                        "job_id": str(job_id),
                        "queue": q_str,
                        "task": t_str,
                        "state": "dead",
                        "attempt": attempt_int,
                        "reason": "lease_expired",
                        "error": "lease expired; max attempts exhausted",
                    },
                )
            else:
                publish_event(
                    "job_updated",
                    {
                        "job_id": str(job_id),
                        "queue": q_str,
                        "task": t_str,
                        "state": "queued",
                        "attempt": attempt_int,
                        "reason": "lease_expired",
                    },
                )

    return ReapResult(
        requeued_ids=requeued_ids,
        dead_ids=dead_ids,
        total_reaped=len(reaped_job_ids),
    )


def ack_job_timed_out(
    job_id: UUID,
    expected_attempt: int,
    *,
    error: str,
    retry_delay_s: float | None = None,
) -> str:
    """Atomically transition a timed-out running job under the fencing guard.

    Marks the active attempt ``timed_out`` and transitions the job to ``queued``
    (with exponential jitter backoff) or ``dead`` when attempts are exhausted.
    Returns ``'queued'``, ``'dead'``, or ``'fenced'``.
    """
    attempt_num = _validate_expected_attempt(expected_attempt)
    if retry_delay_s is not None and retry_delay_s < 0:
        raise ValueError("retry_delay_s must be non-negative.")
    delay_s = (
        float(retry_delay_s) if retry_delay_s is not None else compute_retry_delay_s(attempt_num)
    )

    with transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute(
                _ACK_TIMED_OUT_JOB_SQL,
                (delay_s, error, job_id, attempt_num),
            )
            row = cursor.fetchone()
            if row is None:
                logger.warning(
                    "fenced_stale_ack",
                    action="timed_out",
                    job_id=str(job_id),
                    expected_attempt=attempt_num,
                )
                return "fenced"

            new_state = str(row[0])
            run_at: datetime = row[1]
            queue_name = str(row[2])
            task_name = str(row[3])
            recorded_delay = None if new_state == "dead" else delay_s
            cursor.execute(
                _ACK_TIMED_OUT_ATTEMPT_SQL,
                (error, recorded_delay, job_id, attempt_num),
            )
            att_row = cursor.fetchone()
            duration_s = (int(att_row[0]) / 1000.0) if att_row and att_row[0] is not None else 0.0

        record_job_finished(queue_name, task_name, "timed_out", duration_s)
        if new_state == "queued":
            notify_job_available(job_id, queue_name, run_at)
        publish_event(
            "job_failed",
            {
                "job_id": str(job_id),
                "queue": queue_name,
                "task": task_name,
                "state": new_state,
                "attempt": attempt_num,
                "reason": "timed_out",
                "error": error,
            },
        )

    return new_state


def cancel_job(job_id: UUID) -> str:
    """Cancel a queued job immediately or flag a running job for cooperative cancellation.

    Returns ``'cancelled'``, ``'cancelling'``, ``'not_found'``, or ``'terminal'``.
    """
    with transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute(_LOCK_JOB_STATE_SQL, (job_id,))
            row = cursor.fetchone()
            if row is None:
                return "not_found"

            current_state = str(row[0])
            queue_name = str(row[1])
            task_name = str(row[2])
            if current_state == "queued":
                cursor.execute(_CANCEL_QUEUED_JOB_SQL, (job_id,))
                record_job_finished(queue_name, task_name, "cancelled")
                publish_event(
                    "job_updated",
                    {
                        "job_id": str(job_id),
                        "queue": queue_name,
                        "task": task_name,
                        "state": "cancelled",
                        "reason": "cancelled",
                    },
                )
                return "cancelled"
            if current_state == "running":
                cursor.execute(_REQUEST_RUNNING_CANCEL_SQL, (job_id,))
                publish_event(
                    "job_updated",
                    {
                        "job_id": str(job_id),
                        "queue": queue_name,
                        "task": task_name,
                        "state": "running",
                        "reason": "cancel_requested",
                    },
                )
                return "cancelling"
            return "terminal"


def replay_job(job_id: UUID) -> str:
    """Atomically replay a single dead job back to ``queued`` while preserving attempt history.

    Returns ``'queued'``, ``'not_found'``, or ``'not_dead'``.
    """
    with transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute(_LOCK_JOB_STATE_SQL, (job_id,))
            row = cursor.fetchone()
            if row is None:
                return "not_found"
            if str(row[0]) != "dead":
                return "not_dead"
            task_name = str(row[2])

            cursor.execute(_REPLAY_JOB_SQL, (job_id,))
            updated = cursor.fetchone()
            if updated is None:
                return "not_dead"
            queue_name = str(updated[0])
            run_at: datetime = updated[1]

        notify_job_available(job_id, queue_name, run_at)
        publish_event(
            "job_created",
            {
                "job_id": str(job_id),
                "queue": queue_name,
                "task": task_name,
                "state": "queued",
                "reason": "dlq_replay",
                "run_at": run_at,
            },
        )

    return "queued"


def _escape_ilike(term: str) -> str:
    return term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def replay_dead_jobs(
    *,
    job_ids: Sequence[UUID] | None = None,
    queue: str | None = None,
    task: str | None = None,
    error: str | None = None,
    limit: int = 1000,
) -> list[UUID]:
    """Atomically replay dead jobs matching ``job_ids`` or filters under ``SKIP LOCKED``."""
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
        raise ValueError("limit must be an integer >= 1.")

    id_list: list[UUID] | None = None
    if job_ids is not None:
        id_list = list(job_ids)
        if not id_list:
            return []

    queue_param = queue.strip() if queue is not None and queue.strip() else None
    task_param = task.strip() if task is not None and task.strip() else None
    error_param = (
        f"%{_escape_ilike(error.strip())}%" if error is not None and error.strip() else None
    )

    with transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute(
                _REPLAY_DEAD_JOBS_FILTERED_SQL,
                (
                    id_list,
                    id_list,
                    queue_param,
                    queue_param,
                    task_param,
                    task_param,
                    error_param,
                    error_param,
                    limit,
                ),
            )
            replayed_rows = cursor.fetchall()

        for job_id, queue_name, run_at in replayed_rows:
            notify_job_available(job_id, str(queue_name), run_at)
            publish_event(
                "job_created",
                {
                    "job_id": str(job_id),
                    "queue": str(queue_name),
                    "state": "queued",
                    "reason": "dlq_replay",
                    "run_at": run_at,
                },
            )

    return [row[0] for row in replayed_rows]


@dataclass(frozen=True, slots=True)
class DueSchedule:
    """Locked due cron schedule row returned inside a scheduler tick transaction."""

    id: UUID
    name: str
    cron_expression: str
    task: str
    queue: str
    payload: dict[str, Any]
    last_run_at: datetime | None
    next_run_at: datetime


def claim_due_schedules(*, now: datetime | None = None, limit: int = 100) -> list[DueSchedule]:
    """Select and lock enabled due schedules inside the caller's active transaction."""
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
        raise ValueError("limit must be an integer >= 1.")
    reference_now = (now or datetime.now(tz=UTC)).astimezone(UTC)

    with connection.cursor() as cursor:
        cursor.execute(_CLAIM_DUE_SCHEDULES_SQL, (reference_now, limit))
        rows = cursor.fetchall()

    schedules: list[DueSchedule] = []
    for row in rows:
        raw_payload = row[5]
        payload = (
            json.loads(raw_payload) if isinstance(raw_payload, str) else dict(raw_payload or {})
        )
        schedules.append(
            DueSchedule(
                id=row[0],
                name=str(row[1]),
                cron_expression=str(row[2]),
                task=str(row[3]),
                queue=str(row[4]),
                payload=payload,
                last_run_at=row[6],
                next_run_at=row[7],
            )
        )
    return schedules


def advance_schedule(
    schedule_id: UUID,
    *,
    last_run_at: datetime,
    next_run_at: datetime,
    expected_next_run_at: datetime,
) -> bool:
    """Advance ``last_run_at`` and ``next_run_at`` inside the active scheduler transaction."""
    now_utc = datetime.now(tz=UTC)
    with connection.cursor() as cursor:
        cursor.execute(
            _ADVANCE_SCHEDULE_SQL,
            (
                last_run_at.astimezone(UTC),
                next_run_at.astimezone(UTC),
                now_utc,
                schedule_id,
                expected_next_run_at.astimezone(UTC),
            ),
        )
        return bool(cursor.rowcount > 0)


def next_pending_wake_at(*, include_schedules: bool = False) -> datetime | None:
    """Return the earliest future queued job or enabled schedule UTC run timestamp."""
    candidates: list[datetime] = []
    with connection.cursor() as cursor:
        cursor.execute(_NEXT_QUEUED_RUN_AT_SQL)
        row = cursor.fetchone()
        if row and row[0] is not None:
            candidates.append(row[0].astimezone(UTC))

        if include_schedules:
            cursor.execute(_NEXT_SCHEDULE_RUN_AT_SQL)
            sched_row = cursor.fetchone()
            if sched_row and sched_row[0] is not None:
                candidates.append(sched_row[0].astimezone(UTC))

    return min(candidates) if candidates else None


_OVERVIEW_STATS_SQL = """
WITH window_bounds AS (
    SELECT clock_timestamp() - (%s * INTERVAL '1 second') AS since_ts
),
live_counts AS (
    SELECT
        COUNT(*) FILTER (WHERE state = 'queued') AS queued_count,
        COUNT(*) FILTER (WHERE state = 'running') AS running_count
    FROM forge_job
),
window_outcomes AS (
    SELECT
        COUNT(*) FILTER (
            WHERE state = 'succeeded' AND finished_at >= wb.since_ts
        ) AS succeeded_count,
        COUNT(*) FILTER (WHERE state = 'dead' AND finished_at >= wb.since_ts) AS failed_count,
        COUNT(*) FILTER (
            WHERE state = 'cancelled' AND finished_at >= wb.since_ts
        ) AS cancelled_count,
        COALESCE(
            PERCENTILE_CONT(0.50) WITHIN GROUP (
                ORDER BY GREATEST(0.0, EXTRACT(EPOCH FROM (started_at - run_at)) * 1000.0)
            ) FILTER (WHERE started_at IS NOT NULL AND started_at >= wb.since_ts),
            0.0
        ) AS p50_wait_ms,
        COALESCE(
            PERCENTILE_CONT(0.99) WITHIN GROUP (
                ORDER BY GREATEST(0.0, EXTRACT(EPOCH FROM (started_at - run_at)) * 1000.0)
            ) FILTER (WHERE started_at IS NOT NULL AND started_at >= wb.since_ts),
            0.0
        ) AS p99_wait_ms
    FROM forge_job
    CROSS JOIN window_bounds wb
),
alive_workers AS (
    SELECT COUNT(*) AS workers_alive
    FROM forge_worker
    WHERE status IN ('active', 'draining')
      AND last_heartbeat_at >= clock_timestamp() - INTERVAL '60 seconds'
)
SELECT
    lc.queued_count,
    lc.running_count,
    wo.succeeded_count,
    wo.failed_count,
    wo.cancelled_count,
    wo.p50_wait_ms,
    wo.p99_wait_ms,
    aw.workers_alive
FROM live_counts lc
CROSS JOIN window_outcomes wo
CROSS JOIN alive_workers aw;
"""

_QUEUE_DEPTHS_SQL = """
SELECT q.name, COUNT(j.id) FILTER (WHERE j.state = 'queued')
FROM forge_queue q
LEFT JOIN forge_job j ON j.queue = q.name
GROUP BY q.name;
"""

_WORKERS_ALIVE_SQL = """
SELECT COUNT(*)
FROM forge_worker
WHERE status IN ('active', 'draining')
  AND last_heartbeat_at >= clock_timestamp() - INTERVAL '60 seconds';
"""


def get_overview_stats(*, window_s: int = 3600) -> dict[str, Any]:
    """Compute aggregated queue, throughput, wait percentile, and worker statistics."""
    if isinstance(window_s, bool) or not isinstance(window_s, int) or window_s < 1:
        raise ValueError("window_s must be a positive integer.")

    with connection.cursor() as cursor:
        cursor.execute(_OVERVIEW_STATS_SQL, (window_s,))
        row = cursor.fetchone()

    queued = int(row[0]) if row else 0
    running = int(row[1]) if row else 0
    succeeded = int(row[2]) if row else 0
    failed = int(row[3]) if row else 0
    cancelled = int(row[4]) if row else 0
    p50_wait_ms = float(row[5]) if row and row[5] is not None else 0.0
    p99_wait_ms = float(row[6]) if row and row[6] is not None else 0.0
    workers_alive = int(row[7]) if row else 0

    completed_total = succeeded + failed
    success_rate = (succeeded / completed_total) if completed_total > 0 else 0.0
    window_minutes = window_s / 60.0
    throughput_per_min = completed_total / window_minutes

    return {
        "queued": queued,
        "running": running,
        "succeeded": succeeded,
        "failed": failed,
        "cancelled": cancelled,
        "throughput_per_min": round(throughput_per_min, 4),
        "success_rate": round(success_rate, 6),
        "p50_wait_ms": round(p50_wait_ms, 3),
        "p99_wait_ms": round(p99_wait_ms, 3),
        "queue_depth": queued,
        "workers_alive": workers_alive,
    }


def refresh_gauge_metrics() -> tuple[dict[str, int], int]:
    """Query current queue depths and alive worker count and update Prometheus gauges."""
    with connection.cursor() as cursor:
        cursor.execute(_QUEUE_DEPTHS_SQL)
        queue_depths = {str(row[0]): int(row[1]) for row in cursor.fetchall()}
        cursor.execute(_WORKERS_ALIVE_SQL)
        worker_row = cursor.fetchone()
        workers_alive = int(worker_row[0]) if worker_row else 0

    update_gauges(queue_depths, workers_alive)
    return queue_depths, workers_alive


_SET_QUEUE_PAUSED_SQL = """
UPDATE forge_queue
SET paused = %s,
    updated_at = clock_timestamp()
WHERE name = %s
RETURNING name;
"""


def set_queue_paused(queue_name: str, *, paused: bool) -> bool:
    """Pause or resume a queue cleanly. Returns True if the queue existed."""
    with connection.cursor() as cursor:
        cursor.execute(_SET_QUEUE_PAUSED_SQL, (paused, queue_name))
        row = cursor.fetchone()
    return row is not None
