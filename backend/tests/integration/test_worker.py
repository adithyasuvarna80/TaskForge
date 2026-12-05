"""Integration tests for worker executor, runner, management command, and demo tasks."""

from __future__ import annotations

import threading
import time
from collections.abc import Generator
from io import StringIO
from typing import Any
from unittest.mock import patch

import pytest
from django.core.management import call_command

from demo_tasks.tasks import flaky, resize_image, send_email, slow
from forge.enqueue import enqueue
from forge.models import Attempt, AttemptOutcome, Job, JobState
from forge.registry import JobContext, PermanentError, get_task, task
from forge.sql import claim_jobs
from forge.worker.executor import ExecutionOutcome, execute_job
from forge.worker.runner import WorkerRunner


@pytest.fixture(autouse=True)
def _restore_demo_tasks() -> Generator[None, None, None]:
    """Ensure demo tasks are registered before and after each worker test."""
    _ensure_demo_tasks_registered()
    yield
    _ensure_demo_tasks_registered()


def _ensure_demo_tasks_registered() -> None:
    for name, fn, queue_name, max_attempts in [
        ("send_email", send_email, "emails", 5),
        ("resize_image", resize_image, "default", 3),
        ("flaky", flaky, "default", 4),
        ("slow", slow, "default", 3),
    ]:
        try:
            get_task(name)
        except Exception:
            task(name, queue=queue_name, max_attempts=max_attempts)(fn)


@pytest.mark.django_db
def test_execute_job_demo_tasks_and_success_ack() -> None:
    """execute_job resolves demo tasks and acknowledges successful results."""
    email_job = enqueue("send_email", {"to": "user@example.com", "subject": "Hi"}, queue="emails")
    resize_job = enqueue("resize_image", {"image_id": "img-1", "width": 640}, queue="default")

    claimed_email = claim_jobs(["emails"], worker_id="w-1", limit=1)
    claimed_default = claim_jobs(["default"], worker_id="w-1", limit=1)

    res_email = execute_job(claimed_email[0])
    res_resize = execute_job(claimed_default[0])

    assert res_email.outcome == ExecutionOutcome.SUCCEEDED
    assert res_resize.outcome == ExecutionOutcome.SUCCEEDED

    email_job.refresh_from_db()
    resize_job.refresh_from_db()
    assert email_job.state == JobState.SUCCEEDED
    assert email_job.result is not None
    assert email_job.result["status"] == "sent"
    assert resize_job.state == JobState.SUCCEEDED
    assert resize_job.result is not None
    assert resize_job.result["width"] == 640


@pytest.mark.django_db
def test_execute_job_unknown_task_fails_permanently() -> None:
    """Unknown task names are routed through the permanent-failure path to dead."""
    job = enqueue("missing.handler", {"x": 1}, max_attempts=5)
    claimed = claim_jobs(["default"], worker_id="w-1", limit=1)

    res = execute_job(claimed[0])
    assert res.outcome == ExecutionOutcome.DEAD
    assert res.job_state == JobState.DEAD

    job.refresh_from_db()
    assert job.state == JobState.DEAD
    assert job.finished_at is not None
    assert job.last_error is not None
    assert "missing.handler" in job.last_error

    attempt = Attempt.objects.get(job_id=job.id, attempt_number=1)
    assert attempt.outcome == AttemptOutcome.FAILED


@pytest.mark.django_db
def test_execute_job_handles_retryable_permanent_and_cancelled_outcomes() -> None:
    """execute_job handles retryable errors, PermanentError, and cooperative cancellation."""

    @task("test.always_fails_retryable")
    def always_fails(ctx: JobContext, payload: dict[str, Any]) -> None:
        raise RuntimeError("transient outage")

    @task("test.permanent_fail")
    def permanent_fail(ctx: JobContext, payload: dict[str, Any]) -> None:
        raise PermanentError("bad input")

    retry_job = enqueue("test.always_fails_retryable", {}, max_attempts=3)
    perm_job = enqueue("test.permanent_fail", {}, max_attempts=5)
    cancel_job = enqueue("slow", {"duration_s": 0.05}, max_attempts=3)

    claimed_retry = claim_jobs(["default"], worker_id="w-1", limit=1)[0]
    res_retry = execute_job(claimed_retry)
    assert res_retry.outcome == ExecutionOutcome.RETRY_SCHEDULED
    retry_job.refresh_from_db()
    assert retry_job.state == JobState.QUEUED
    assert retry_job.attempts == 1
    assert retry_job.last_error == "transient outage"

    claimed_perm = claim_jobs(["default"], worker_id="w-1", limit=1)[0]
    res_perm = execute_job(claimed_perm)
    assert res_perm.outcome == ExecutionOutcome.DEAD
    perm_job.refresh_from_db()
    assert perm_job.state == JobState.DEAD
    assert perm_job.last_error == "bad input"

    claimed_cancel = claim_jobs(["default"], worker_id="w-1", limit=1)[0]
    Job.objects.filter(id=cancel_job.id).update(cancel_requested=True)
    res_cancel = execute_job(claimed_cancel)
    assert res_cancel.outcome == ExecutionOutcome.CANCELLED
    cancel_job.refresh_from_db()
    assert cancel_job.state == JobState.CANCELLED


@pytest.mark.django_db
def test_flaky_demo_task_retries_then_succeeds() -> None:
    """flaky demo task fails on early attempts and succeeds once fail_until is reached."""
    job = enqueue("flaky", {"fail_until_attempt": 2}, max_attempts=4)

    claimed1 = claim_jobs(["default"], worker_id="w-1", limit=1)[0]
    res1 = execute_job(claimed1)
    assert res1.outcome == ExecutionOutcome.RETRY_SCHEDULED

    Job.objects.filter(id=job.id).update(run_at=job.created_at)
    claimed2 = claim_jobs(["default"], worker_id="w-1", limit=1)[0]
    res2 = execute_job(claimed2)
    assert res2.outcome == ExecutionOutcome.SUCCEEDED

    job.refresh_from_db()
    assert job.state == JobState.SUCCEEDED
    assert job.attempts == 2


@pytest.mark.django_db(transaction=True)
def test_worker_runner_enforces_concurrency_capacity_and_clean_shutdown() -> None:
    """WorkerRunner never claims more than free slots and drains in-flight work on stop()."""
    entered = threading.Event()
    release = threading.Event()
    lock = threading.Lock()
    active = 0
    max_observed = 0

    @task("test.blocking_task")
    def blocking_task(ctx: JobContext, payload: dict[str, Any]) -> dict[str, Any]:
        nonlocal active, max_observed
        with lock:
            active += 1
            max_observed = max(max_observed, active)
            if active == 2:
                entered.set()
        release.wait(timeout=5)
        with lock:
            active -= 1
        return {"index": payload["index"]}

    total_jobs = 5
    for i in range(total_jobs):
        enqueue("test.blocking_task", {"index": i}, queue="default")

    runner = WorkerRunner(
        queues=["default"],
        concurrency=2,
        worker_id="runner-cap-test",
        poll_interval_s=0.05,
        lease_s=30,
    )

    runner_thread = threading.Thread(target=runner.run, daemon=True)
    runner_thread.start()

    assert entered.wait(timeout=5), "Expected 2 concurrent jobs to start"
    # Give the runner loop a moment to attempt another poll while full
    time.sleep(0.15)
    assert runner.active_count <= 2
    assert Job.objects.filter(state=JobState.RUNNING).count() <= 2
    assert Job.objects.filter(state=JobState.QUEUED).count() == 3

    # Unblock tasks and wait until all 5 complete
    release.set()
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if Job.objects.filter(state=JobState.SUCCEEDED).count() == total_jobs:
            break
        time.sleep(0.05)

    runner.stop(wait=True)
    runner_thread.join(timeout=5)
    assert not runner_thread.is_alive()
    assert runner.active_count == 0
    assert max_observed == 2
    assert Job.objects.filter(state=JobState.SUCCEEDED).count() == total_jobs


@pytest.mark.django_db
def test_forge_worker_management_command_parses_args_and_runs_runner() -> None:
    """forge_worker command configures WorkerRunner with --queues and --concurrency."""
    out = StringIO()
    with patch("forge.management.commands.forge_worker.WorkerRunner") as mock_runner_cls:
        mock_instance = mock_runner_cls.return_value
        call_command(
            "forge_worker",
            "--queues",
            "emails,default",
            "--concurrency",
            "4",
            stdout=out,
        )

    mock_runner_cls.assert_called_once()
    call_kwargs = mock_runner_cls.call_args.kwargs
    assert call_kwargs["queues"] == ["emails", "default"]
    assert call_kwargs["concurrency"] == 4
    mock_instance.run.assert_called_once()
