"""Transactional, idempotent PostgreSQL job enqueue engine."""

from __future__ import annotations

import json
import math
from datetime import UTC, datetime, timedelta
from typing import Any

from django.db import connection, transaction

from forge.events import notify_job_available, publish_event
from forge.ids import uuid7
from forge.metrics import record_job_enqueued
from forge.models import Job, JobState, Queue

_ENSURE_QUEUE_SQL = """
INSERT INTO forge_queue (
    name,
    paused,
    default_max_attempts,
    default_timeout_s,
    default_priority,
    created_at,
    updated_at
)
VALUES (%s, FALSE, 3, 300, 0, %s, %s)
ON CONFLICT (name) DO NOTHING;
"""

_INSERT_JOB_SQL = """
INSERT INTO forge_job (
    id,
    queue,
    task,
    payload,
    state,
    priority,
    run_at,
    attempts,
    replay_count,
    max_attempts,
    timeout_s,
    idempotency_key,
    cancel_requested,
    created_at
)
VALUES (
    %s, %s, %s, %s::jsonb, %s, %s, %s, 0, 0, %s, %s, %s, FALSE, %s
)
RETURNING id;
"""

_INSERT_IDEMPOTENT_JOB_SQL = """
INSERT INTO forge_job (
    id,
    queue,
    task,
    payload,
    state,
    priority,
    run_at,
    attempts,
    replay_count,
    max_attempts,
    timeout_s,
    idempotency_key,
    cancel_requested,
    created_at
)
VALUES (
    %s, %s, %s, %s::jsonb, %s, %s, %s, 0, 0, %s, %s, %s, FALSE, %s
)
ON CONFLICT (queue, idempotency_key) WHERE idempotency_key IS NOT NULL
DO NOTHING
RETURNING id;
"""


def _validate_task(task: str) -> str:
    if not isinstance(task, str) or not task.strip():
        raise ValueError("task must be a non-empty string.")
    stripped = task.strip()
    if len(stripped) > 255:
        raise ValueError("task length must not exceed 255 characters.")
    return stripped


def _validate_queue_name(queue: str) -> str:
    if not isinstance(queue, str) or not queue.strip():
        raise ValueError("queue must be a non-empty string.")
    stripped = queue.strip()
    if len(stripped) > 128:
        raise ValueError("queue length must not exceed 128 characters.")
    return stripped


def _serialize_payload(payload: dict[str, Any] | None) -> str:
    if payload is None:
        return "{}"
    if not isinstance(payload, dict):
        raise TypeError("payload must be a JSON object (dict) or None.")
    return json.dumps(payload, allow_nan=False)


def _validate_idempotency_key(idempotency_key: str | None) -> str | None:
    if idempotency_key is None:
        return None
    if not isinstance(idempotency_key, str) or not idempotency_key.strip():
        raise ValueError("idempotency_key must be a non-empty string when provided.")
    if len(idempotency_key) > 255:
        raise ValueError("idempotency_key length must not exceed 255 characters.")
    return idempotency_key


def _resolve_run_at(
    run_at: datetime | None,
    delay_seconds: float | None,
    now: datetime,
) -> datetime:
    if run_at is not None and delay_seconds is not None:
        raise ValueError("Provide either run_at or delay_seconds, not both.")
    if delay_seconds is not None:
        if isinstance(delay_seconds, bool) or not math.isfinite(delay_seconds):
            raise ValueError("delay_seconds must be a finite non-negative number.")
        if delay_seconds < 0:
            raise ValueError("delay_seconds must be non-negative.")
        return now + timedelta(seconds=delay_seconds)
    if run_at is not None:
        if run_at.tzinfo is None or run_at.utcoffset() is None:
            raise ValueError("run_at must be a timezone-aware datetime.")
        return run_at.astimezone(UTC)
    return now


def enqueue_with_status(
    task: str,
    payload: dict[str, Any] | None = None,
    *,
    queue: str = "default",
    priority: int | None = None,
    run_at: datetime | None = None,
    delay_seconds: float | None = None,
    max_attempts: int | None = None,
    timeout_s: int | None = None,
    idempotency_key: str | None = None,
) -> tuple[Job, bool]:
    """Enqueue a background job atomically and return ``(job, created)``.

    Idempotency semantics:
        When ``idempotency_key`` is provided, uniqueness is scoped to
        ``(queue, idempotency_key)``. If a job with the same
        ``(queue, idempotency_key)`` already exists—even if the new call
        supplies a different ``task``, ``payload``, or options—the existing
        ``Job`` is returned unmodified with ``created=False``.

    Transactional behavior:
        Uses ``transaction.atomic()`` so callers can compose this function
        inside an outer database transaction; rolling back the outer
        transaction rolls back the enqueued job.
    """
    validated_task = _validate_task(task)
    validated_queue = _validate_queue_name(queue)
    payload_json = _serialize_payload(payload)
    validated_key = _validate_idempotency_key(idempotency_key)

    now = datetime.now(tz=UTC)
    effective_run_at = _resolve_run_at(run_at, delay_seconds, now)

    if max_attempts is not None and max_attempts < 1:
        raise ValueError("max_attempts must be at least 1.")
    if timeout_s is not None and timeout_s < 1:
        raise ValueError("timeout_s must be at least 1.")

    with transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute(_ENSURE_QUEUE_SQL, [validated_queue, now, now])

        queue_obj = Queue.objects.get(name=validated_queue)
        effective_priority = priority if priority is not None else queue_obj.default_priority
        effective_max_attempts = (
            max_attempts if max_attempts is not None else queue_obj.default_max_attempts
        )
        effective_timeout_s = timeout_s if timeout_s is not None else queue_obj.default_timeout_s

        new_id = uuid7()
        sql = _INSERT_IDEMPOTENT_JOB_SQL if validated_key is not None else _INSERT_JOB_SQL
        params = (
            new_id,
            validated_queue,
            validated_task,
            payload_json,
            JobState.QUEUED,
            effective_priority,
            effective_run_at,
            effective_max_attempts,
            effective_timeout_s,
            validated_key,
            now,
        )

        with connection.cursor() as cursor:
            cursor.execute(sql, params)
            inserted = cursor.fetchone()

        if inserted is not None:
            job = Job.objects.select_related("queue").get(pk=inserted[0])
            record_job_enqueued(job.queue_id, job.task)
            notify_job_available(job.id, job.queue_id, job.run_at)
            publish_event(
                "job_created",
                {
                    "job_id": str(job.id),
                    "queue": job.queue_id,
                    "task": job.task,
                    "state": job.state,
                    "run_at": job.run_at,
                },
            )
            return job, True

        assert validated_key is not None
        existing = Job.objects.select_related("queue").get(
            queue_id=validated_queue,
            idempotency_key=validated_key,
        )
        return existing, False


def enqueue(
    task: str,
    payload: dict[str, Any] | None = None,
    *,
    queue: str = "default",
    priority: int | None = None,
    run_at: datetime | None = None,
    delay_seconds: float | None = None,
    max_attempts: int | None = None,
    timeout_s: int | None = None,
    idempotency_key: str | None = None,
) -> Job:
    """Enqueue a background job atomically in PostgreSQL and return the Job."""
    job, _ = enqueue_with_status(
        task,
        payload,
        queue=queue,
        priority=priority,
        run_at=run_at,
        delay_seconds=delay_seconds,
        max_attempts=max_attempts,
        timeout_s=timeout_s,
        idempotency_key=idempotency_key,
    )
    return job
