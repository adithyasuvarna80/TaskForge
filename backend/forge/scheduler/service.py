"""Transactional CRUD operations for TaskForge cron schedules."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from django.db import transaction

from forge.models import Queue, Schedule
from forge.scheduler.cron import compute_next_run_at, validate_cron_expression

_UNSET = object()


def _validate_schedule_name(name: str) -> str:
    if not isinstance(name, str) or not name.strip():
        raise ValueError("Schedule name must be a non-empty string.")
    stripped = name.strip()
    if len(stripped) > 255:
        raise ValueError("Schedule name must not exceed 255 characters.")
    return stripped


def _validate_task_name(task: str) -> str:
    if not isinstance(task, str) or not task.strip():
        raise ValueError("task must be a non-empty string.")
    stripped = task.strip()
    if len(stripped) > 255:
        raise ValueError("task must not exceed 255 characters.")
    return stripped


def _validate_queue_name(queue: str) -> str:
    if not isinstance(queue, str) or not queue.strip():
        raise ValueError("queue must be a non-empty string.")
    stripped = queue.strip()
    if len(stripped) > 128:
        raise ValueError("queue must not exceed 128 characters.")
    return stripped


def _validate_payload(payload: dict[str, Any] | None) -> dict[str, Any]:
    if payload is None:
        return {}
    if not isinstance(payload, dict):
        raise TypeError("payload must be a JSON object (dict) or None.")
    json.dumps(payload, allow_nan=False)
    return dict(payload)


def create_schedule(
    *,
    name: str,
    cron_expression: str,
    task: str,
    queue: str = "default",
    payload: dict[str, Any] | None = None,
    enabled: bool = True,
    next_run_at: datetime | None = None,
) -> Schedule:
    """Create a recurring Schedule and calculate its initial UTC ``next_run_at``."""
    clean_name = _validate_schedule_name(name)
    clean_cron = validate_cron_expression(cron_expression)
    clean_task = _validate_task_name(task)
    clean_queue = _validate_queue_name(queue)
    clean_payload = _validate_payload(payload)

    if next_run_at is not None:
        if next_run_at.tzinfo is None or next_run_at.utcoffset() is None:
            raise ValueError("next_run_at must be timezone-aware.")
        effective_next = next_run_at.astimezone(UTC)
    else:
        effective_next = compute_next_run_at(clean_cron)

    with transaction.atomic():
        queue_obj, _ = Queue.objects.get_or_create(name=clean_queue)
        schedule = Schedule.objects.create(
            name=clean_name,
            cron_expression=clean_cron,
            task=clean_task,
            queue=queue_obj,
            payload=clean_payload,
            enabled=bool(enabled),
            next_run_at=effective_next,
        )
    return schedule


def update_schedule(
    schedule_id: UUID,
    *,
    name: Any = _UNSET,
    cron_expression: Any = _UNSET,
    task: Any = _UNSET,
    queue: Any = _UNSET,
    payload: Any = _UNSET,
    enabled: Any = _UNSET,
    next_run_at: Any = _UNSET,
) -> Schedule:
    """Update an existing Schedule, recalculating UTC ``next_run_at`` when needed."""
    with transaction.atomic():
        schedule = Schedule.objects.select_for_update().select_related("queue").get(pk=schedule_id)
        was_enabled = schedule.enabled
        cron_changed = False

        if name is not _UNSET:
            schedule.name = _validate_schedule_name(name)
        if cron_expression is not _UNSET:
            clean_cron = validate_cron_expression(cron_expression)
            cron_changed = clean_cron != schedule.cron_expression
            schedule.cron_expression = clean_cron
        if task is not _UNSET:
            schedule.task = _validate_task_name(task)
        if queue is not _UNSET:
            clean_queue = _validate_queue_name(queue)
            queue_obj, _ = Queue.objects.get_or_create(name=clean_queue)
            schedule.queue = queue_obj
        if payload is not _UNSET:
            schedule.payload = _validate_payload(payload)
        if enabled is not _UNSET:
            schedule.enabled = bool(enabled)

        if next_run_at is not _UNSET and next_run_at is not None:
            if next_run_at.tzinfo is None or next_run_at.utcoffset() is None:
                raise ValueError("next_run_at must be timezone-aware.")
            schedule.next_run_at = next_run_at.astimezone(UTC)
        elif cron_changed or (not was_enabled and schedule.enabled):
            schedule.next_run_at = compute_next_run_at(schedule.cron_expression)

        schedule.save()
    return schedule


def delete_schedule(schedule_id: UUID) -> bool:
    """Delete a Schedule by UUID; returns True if deleted, False if not found."""
    deleted_count, _ = Schedule.objects.filter(pk=schedule_id).delete()
    return bool(deleted_count > 0)


def get_schedule(schedule_id: UUID) -> Schedule:
    """Fetch a single Schedule by UUID."""
    return Schedule.objects.select_related("queue").get(pk=schedule_id)


def list_schedules() -> list[Schedule]:
    """List all Schedules ordered by name."""
    return list(Schedule.objects.select_related("queue").order_by("name"))
