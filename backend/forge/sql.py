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
from datetime import datetime
from typing import Any
from uuid import UUID

import structlog
from django.db import connection, transaction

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
    j.started_at;
"""

_INSERT_ATTEMPT_SQL = """
INSERT INTO forge_attempt (
    job_id,
    attempt_number,
    worker_id,
    started_at,
    outcome
)
VALUES (%s, %s, %s, clock_timestamp(), 'running');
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
  AND attempts = %s;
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
  AND outcome = 'running';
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
RETURNING state;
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
  AND outcome = 'running';
"""

_ACK_CANCELLED_JOB_SQL = """
UPDATE forge_job
SET state = 'cancelled',
    finished_at = clock_timestamp(),
    worker_id = NULL,
    lease_expires_at = NULL
WHERE id = %s
  AND state = 'running'
  AND attempts = %s;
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
  AND outcome = 'running';
"""

_IS_CANCEL_REQUESTED_SQL = """
SELECT cancel_requested
FROM forge_job
WHERE id = %s;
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
RETURNING j.id, j.attempts, j.state;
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

        attempt_params = [(item.id, item.attempts, normalized_worker_id) for item in claimed]
        with connection.cursor() as cursor:
            cursor.executemany(_INSERT_ATTEMPT_SQL, attempt_params)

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
            if cursor.rowcount == 0:
                logger.warning(
                    "fenced_stale_ack",
                    action="succeeded",
                    job_id=str(job_id),
                    expected_attempt=attempt_num,
                )
                return False

            cursor.execute(
                _ACK_SUCCEEDED_ATTEMPT_SQL,
                (job_id, attempt_num),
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

    return new_state


def ack_job_cancelled(job_id: UUID, expected_attempt: int) -> bool:
    """Atomically acknowledge cooperative cancellation under the fencing guard."""
    attempt_num = _validate_expected_attempt(expected_attempt)

    with transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute(_ACK_CANCELLED_JOB_SQL, (job_id, attempt_num))
            if cursor.rowcount == 0:
                logger.warning(
                    "fenced_stale_ack",
                    action="cancelled",
                    job_id=str(job_id),
                    expected_attempt=attempt_num,
                )
                return False

            cursor.execute(_ACK_CANCELLED_ATTEMPT_SQL, (job_id, attempt_num))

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
            return bool(cursor.rowcount > 0)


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
            return bool(cursor.rowcount > 0)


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

            for job_id, attempt_num, new_state in updated_rows:
                reaped_job_ids.append(job_id)
                reaped_attempts.append(int(attempt_num))
                if new_state == "dead":
                    dead_ids.append(job_id)
                else:
                    requeued_ids.append(job_id)

            cursor.execute(
                _MARK_REAPED_ATTEMPTS_LOST_SQL,
                (reaped_job_ids, reaped_attempts),
            )

    return ReapResult(
        requeued_ids=requeued_ids,
        dead_ids=dead_ids,
        total_reaped=len(reaped_job_ids),
    )
