"""Integration tests for soft timeouts and queued/running cancellation (Prompt 4.3)."""

from __future__ import annotations

import threading
import time
from uuid import uuid4

import pytest
from django.contrib.auth import get_user_model
from django.contrib.auth.models import Group
from django.db import close_old_connections
from rest_framework.test import APIClient

from api.auth import generate_api_key
from api.permissions import DEMO_READONLY_GROUP
from forge.enqueue import enqueue
from forge.models import Attempt, AttemptOutcome, Job, JobState
from forge.registry import JobContext, clear_registry, task
from forge.sql import (
    ack_job_cancelled,
    ack_job_succeeded,
    ack_job_timed_out,
    cancel_job,
    claim_jobs,
    is_job_cancel_requested,
)
from forge.worker.runner import WorkerRunner


@pytest.fixture
def cancel_client(db: None) -> APIClient:
    user_model = get_user_model()
    user = user_model.objects.create_user(username="cancel_owner", password="test-password-123")
    _, raw_key = generate_api_key(name="cancel-key", created_by=user)
    client = APIClient()
    client.credentials(HTTP_AUTHORIZATION=f"Bearer {raw_key}")
    return client


@pytest.mark.django_db
def test_cancel_queued_job_via_sql_and_api_prevents_claim(cancel_client: APIClient) -> None:
    """Cancelling a queued job immediately transitions it to cancelled and blocks claiming."""
    job = enqueue("send_email", {"to": "cancel@example.com"})
    resp = cancel_client.post(f"/api/v1/jobs/{job.id}/cancel", format="json")
    assert resp.status_code == 200
    assert resp.json()["state"] == JobState.CANCELLED
    assert resp.json()["cancel_requested"] is True

    # Already terminal -> 409 Conflict; missing -> 404; demo_readonly -> 403
    assert cancel_client.post(f"/api/v1/jobs/{job.id}/cancel", format="json").status_code == 409
    assert cancel_client.post(f"/api/v1/jobs/{uuid4()}/cancel", format="json").status_code == 404

    user_model = get_user_model()
    demo_user = user_model.objects.create_user(username="cancel_demo", password="pw-123")
    group, _ = Group.objects.get_or_create(name=DEMO_READONLY_GROUP)
    demo_user.groups.add(group)
    _, demo_key = generate_api_key(name="demo-cancel", created_by=demo_user)
    demo = APIClient()
    demo.credentials(HTTP_AUTHORIZATION=f"Bearer {demo_key}")
    q2 = enqueue("send_email", {"to": "stay@example.com"})
    assert demo.post(f"/api/v1/jobs/{q2.id}/cancel", format="json").status_code == 403

    assert cancel_job(q2.id) == "cancelled"
    assert claim_jobs(["default"], worker_id="w-1", limit=10) == []


@pytest.mark.django_db(transaction=True)
def test_running_job_observes_check_cancelled_and_fences_stale_worker() -> None:
    """Running worker exits via check_cancelled(); stale workers cannot cancel newer attempts."""
    clear_registry()
    started = threading.Event()
    cancelled_seen = threading.Event()

    @task("cancellable_job", queue="default", max_attempts=3)
    def _cancellable(ctx: JobContext, payload: dict[str, object]) -> dict[str, bool]:
        started.set()
        for _ in range(50):
            ctx.check_cancelled()
            time.sleep(0.05)
        return {"finished": True}

    runner = WorkerRunner(
        queues=["default"],
        concurrency=1,
        poll_interval_s=0.05,
        heartbeat_interval_s=0.2,
        reaper_interval_s=5.0,
        shutdown_timeout_s=2.0,
    )
    t = threading.Thread(target=runner.run, daemon=True)
    try:
        job = enqueue("cancellable_job", {"k": 1})
        t.start()
        assert started.wait(timeout=5.0)

        assert cancel_job(job.id) == "cancelling"
        assert is_job_cancel_requested(job.id) is True

        for _ in range(40):
            job.refresh_from_db()
            if job.state == JobState.CANCELLED:
                cancelled_seen.set()
                break
            time.sleep(0.05)
        assert cancelled_seen.is_set()

        attempt = Attempt.objects.get(job_id=job.id, attempt_number=1)
        assert attempt.outcome == AttemptOutcome.CANCELLED

        # Stale worker on attempt 1 cannot cancel a newer running attempt 2
        other = enqueue("cancellable_job", {"k": 2}, max_attempts=3)
        claim_jobs(["default"], worker_id="w-old", limit=1)
        ack_job_timed_out(other.id, 1, error="timed out", retry_delay_s=0.0)
        claim_jobs(["default"], worker_id="w-new", limit=1)
        assert ack_job_cancelled(other.id, 1) is False
        other.refresh_from_db()
        assert other.state == JobState.RUNNING
        assert other.attempts == 2
        assert ack_job_succeeded(other.id, 2, result={"ok": True}) is True
    finally:
        runner.stop(wait=True)
        t.join(timeout=5.0)
        clear_registry()
        Job.objects.all().delete()
        close_old_connections()


@pytest.mark.django_db(transaction=True)
def test_soft_timeout_records_timed_out_stops_heartbeating_and_retries() -> None:
    """Soft timeout marks Attempt timed_out, stops heartbeating, retries, and fences late thread."""
    clear_registry()
    release_slow = threading.Event()
    entered = threading.Event()
    calls: list[int] = []

    @task("slow_timeout_task", queue="default", max_attempts=2, timeout_s=1)
    def _slow_then_fast(ctx: JobContext, payload: dict[str, object]) -> dict[str, int]:
        calls.append(ctx.attempt)
        if ctx.attempt == 1:
            entered.set()
            release_slow.wait(timeout=5.0)
            return {"stale": 1}
        return {"ok": ctx.attempt}

    runner = WorkerRunner(
        queues=["default"],
        concurrency=2,
        poll_interval_s=0.05,
        heartbeat_interval_s=0.1,
        reaper_interval_s=5.0,
        shutdown_timeout_s=2.0,
    )
    t = threading.Thread(target=runner.run, daemon=True)
    try:
        job = enqueue("slow_timeout_task", {"x": 1}, max_attempts=2, timeout_s=1)
        t.start()
        assert entered.wait(timeout=5.0)

        # Wait past 1s soft timeout so attempt 1 times out while thread is still blocked.
        timed_out_observed = False
        for _ in range(50):
            job.refresh_from_db()
            if (
                job.attempts == 1
                and job.state in (JobState.QUEUED, JobState.RUNNING)
                and job.last_error
            ):
                if Attempt.objects.filter(
                    job_id=job.id, attempt_number=1, outcome=AttemptOutcome.TIMED_OUT
                ).exists():
                    timed_out_observed = True
                    break
            time.sleep(0.05)

        assert timed_out_observed is True
        # Worker must stop heartbeating the timed-out attempt immediately.
        assert runner._tracker.leased_count == 0

        # Force queued retry immediately without waiting backoff, then release stale thread.
        Job.objects.filter(pk=job.id, state=JobState.QUEUED).update(run_at=job.created_at)
        release_slow.set()

        succeeded = False
        for _ in range(50):
            job.refresh_from_db()
            if job.state == JobState.SUCCEEDED:
                succeeded = True
                break
            time.sleep(0.05)

        assert succeeded is True
        assert job.attempts == 2
        assert job.result == {"ok": 2}
        outcomes = [
            (a.attempt_number, a.outcome)
            for a in Attempt.objects.filter(job_id=job.id).order_by("attempt_number")
        ]
        assert outcomes == [
            (1, AttemptOutcome.TIMED_OUT),
            (2, AttemptOutcome.SUCCEEDED),
        ]
    finally:
        release_slow.set()
        runner.stop(wait=True)
        t.join(timeout=5.0)
        clear_registry()
        Job.objects.all().delete()
        close_old_connections()
