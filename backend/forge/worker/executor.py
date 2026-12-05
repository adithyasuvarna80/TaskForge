"""Single-job execution engine delegating lifecycle transitions to forge.sql."""

from __future__ import annotations

import traceback
from dataclasses import dataclass
from enum import StrEnum
from uuid import UUID

import structlog
from django.db import connections

from forge.registry import (
    JobCancelledError,
    JobContext,
    PermanentError,
    TaskNotFoundError,
    get_task,
)
from forge.sql import (
    ClaimedJob,
    ack_job_cancelled,
    ack_job_failed,
    ack_job_succeeded,
    is_job_cancel_requested,
)

logger = structlog.get_logger("forge.worker.executor")


class ExecutionOutcome(StrEnum):
    """Result classification for a single executed job attempt."""

    SUCCEEDED = "succeeded"
    RETRY_SCHEDULED = "retry_scheduled"
    DEAD = "dead"
    CANCELLED = "cancelled"
    FENCED = "fenced"


@dataclass(frozen=True, slots=True)
class ExecutionResult:
    """Outcome summary returned by ``execute_job``."""

    job_id: UUID
    attempt: int
    outcome: ExecutionOutcome
    job_state: str
    error: str | None = None


def execute_job(job: ClaimedJob) -> ExecutionResult:
    """Resolve and execute a claimed job, acknowledging the outcome via forge.sql."""
    try:
        definition = get_task(job.task)
    except TaskNotFoundError as exc:
        err_msg = str(exc)
        logger.warning(
            "unknown_task_handler",
            job_id=str(job.id),
            attempt=job.attempts,
            task=job.task,
            queue=job.queue,
        )
        new_state = ack_job_failed(
            job.id,
            job.attempts,
            error=err_msg,
            permanent=True,
        )
        outcome = ExecutionOutcome.FENCED if new_state == "fenced" else ExecutionOutcome.DEAD
        return ExecutionResult(
            job_id=job.id,
            attempt=job.attempts,
            outcome=outcome,
            job_state=new_state,
            error=err_msg,
        )

    ctx = JobContext(
        job_id=job.id,
        attempt=job.attempts,
        max_attempts=job.max_attempts,
        queue=job.queue,
        task=job.task,
        cancel_checker=lambda: is_job_cancel_requested(job.id),
    )

    try:
        ctx.check_cancelled()
        result = definition.handler(ctx, job.payload)
    except JobCancelledError as exc:
        acknowledged = ack_job_cancelled(job.id, job.attempts)
        if not acknowledged:
            return ExecutionResult(
                job_id=job.id,
                attempt=job.attempts,
                outcome=ExecutionOutcome.FENCED,
                job_state="fenced",
                error=str(exc),
            )
        return ExecutionResult(
            job_id=job.id,
            attempt=job.attempts,
            outcome=ExecutionOutcome.CANCELLED,
            job_state="cancelled",
        )
    except PermanentError as exc:
        err_msg = str(exc) or exc.__class__.__name__
        tb_text = traceback.format_exc()
        new_state = ack_job_failed(
            job.id,
            job.attempts,
            error=err_msg,
            traceback_text=tb_text,
            permanent=True,
        )
        outcome = ExecutionOutcome.FENCED if new_state == "fenced" else ExecutionOutcome.DEAD
        return ExecutionResult(
            job_id=job.id,
            attempt=job.attempts,
            outcome=outcome,
            job_state=new_state,
            error=err_msg,
        )
    except Exception as exc:
        err_msg = str(exc) or exc.__class__.__name__
        tb_text = traceback.format_exc()
        new_state = ack_job_failed(
            job.id,
            job.attempts,
            error=err_msg,
            traceback_text=tb_text,
            permanent=False,
        )
        if new_state == "fenced":
            outcome = ExecutionOutcome.FENCED
        elif new_state == "dead":
            outcome = ExecutionOutcome.DEAD
        else:
            outcome = ExecutionOutcome.RETRY_SCHEDULED
        return ExecutionResult(
            job_id=job.id,
            attempt=job.attempts,
            outcome=outcome,
            job_state=new_state,
            error=err_msg,
        )

    try:
        acknowledged = ack_job_succeeded(job.id, job.attempts, result=result)
    except (TypeError, ValueError) as exc:
        err_msg = f"Task result is not JSON-serializable: {exc}"
        tb_text = traceback.format_exc()
        new_state = ack_job_failed(
            job.id,
            job.attempts,
            error=err_msg,
            traceback_text=tb_text,
            permanent=True,
        )
        outcome = ExecutionOutcome.FENCED if new_state == "fenced" else ExecutionOutcome.DEAD
        return ExecutionResult(
            job_id=job.id,
            attempt=job.attempts,
            outcome=outcome,
            job_state=new_state,
            error=err_msg,
        )

    if not acknowledged:
        return ExecutionResult(
            job_id=job.id,
            attempt=job.attempts,
            outcome=ExecutionOutcome.FENCED,
            job_state="fenced",
        )

    return ExecutionResult(
        job_id=job.id,
        attempt=job.attempts,
        outcome=ExecutionOutcome.SUCCEEDED,
        job_state="succeeded",
    )


def execute_job_in_worker_thread(job: ClaimedJob) -> ExecutionResult:
    """Run ``execute_job`` with Django DB connection cleanup before and after work."""
    connections.close_all()
    try:
        return execute_job(job)
    finally:
        connections.close_all()
