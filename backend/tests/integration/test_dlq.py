"""Integration tests for Dead-Letter Queue (DLQ), replay, and permissions (Prompt 4.1)."""

from __future__ import annotations

from uuid import uuid4

import pytest
from django.contrib.auth import get_user_model
from django.contrib.auth.models import Group
from django.db import close_old_connections
from rest_framework.test import APIClient

from api.auth import generate_api_key
from api.permissions import DEMO_READONLY_GROUP
from forge.dlq import replay_dead_jobs, replay_job
from forge.enqueue import enqueue
from forge.models import Attempt, AttemptOutcome, Job, JobState
from forge.registry import PermanentError, clear_registry, task
from forge.sql import ack_job_failed, ack_job_succeeded, claim_jobs, reap_expired_leases
from forge.worker.executor import ExecutionOutcome, execute_job


@pytest.fixture
def api_client(db: None) -> APIClient:
    """Authenticated standard producer API client."""
    user_model = get_user_model()
    user = user_model.objects.create_user(username="dlq_owner", password="test-password-123")
    _, raw_key = generate_api_key(name="dlq-key", created_by=user)
    client = APIClient()
    client.credentials(HTTP_AUTHORIZATION=f"Bearer {raw_key}")
    return client


@pytest.fixture
def demo_client(db: None) -> APIClient:
    """Authenticated read-only demo user client."""
    user_model = get_user_model()
    user = user_model.objects.create_user(username="dlq_demo", password="test-password-123")
    group, _ = Group.objects.get_or_create(name=DEMO_READONLY_GROUP)
    user.groups.add(group)
    _, raw_key = generate_api_key(name="dlq-demo-key", created_by=user)
    client = APIClient()
    client.credentials(HTTP_AUTHORIZATION=f"Bearer {raw_key}")
    return client


def _make_dead_job(
    task_name: str,
    *,
    queue: str = "default",
    error: str = "Permanent failure",
    max_attempts: int = 2,
) -> Job:
    job = enqueue(task_name, {"sample": 1}, queue=queue, max_attempts=max_attempts)
    for attempt in range(1, max_attempts + 1):
        claimed = claim_jobs([queue], worker_id="worker-dlq", limit=10)
        assert any(item.id == job.id and item.attempts == attempt for item in claimed)
        ack_job_failed(
            job.id,
            attempt,
            error=error,
            traceback_text=f"Traceback attempt {attempt}",
            retry_delay_s=0.0,
        )
    job.refresh_from_db()
    assert job.state == JobState.DEAD
    return job


@pytest.mark.django_db
def test_dead_job_transitions_from_permanent_error_and_reaper_exhaustion() -> None:
    """Jobs enter dead state on PermanentError or when reaper exhausts max_attempts."""
    clear_registry()
    try:

        @task("perm_fail_task", queue="billing")
        def _perm_fail(ctx: object, payload: dict[str, object]) -> None:
            raise PermanentError("invalid customer token")

        perm_job = enqueue("perm_fail_task", {"id": 1}, queue="billing", max_attempts=3)
        claimed = claim_jobs(["billing"], worker_id="w-1", limit=1)
        assert len(claimed) == 1
        result = execute_job(claimed[0])
        assert result.outcome == ExecutionOutcome.DEAD
        perm_job.refresh_from_db()
        assert perm_job.state == JobState.DEAD
        assert perm_job.attempts == 1
        assert perm_job.finished_at is not None

        reaped_job = enqueue("perm_fail_task", {"id": 2}, queue="billing", max_attempts=1)
        claim_jobs(["billing"], worker_id="w-dead", limit=1, lease_s=1)
        Job.objects.filter(pk=reaped_job.pk).update(
            lease_expires_at=reaped_job.created_at,
        )
        reap = reap_expired_leases(limit=10)
        assert reaped_job.id in reap.dead_ids
        reaped_job.refresh_from_db()
        assert reaped_job.state == JobState.DEAD
    finally:
        clear_registry()


@pytest.mark.django_db
def test_dlq_listing_filters_grouping_and_complete_attempt_history(api_client: APIClient) -> None:
    """GET /api/v1/dlq filters by task/queue/error, groups related errors, and shows attempts."""
    j1 = _make_dead_job(
        "charge_card",
        queue="billing",
        error="Gateway timeout for invoice 1001",
        max_attempts=2,
    )
    j2 = _make_dead_job(
        "charge_card",
        queue="billing",
        error="Gateway timeout for invoice 2045",
        max_attempts=1,
    )
    j3 = _make_dead_job(
        "send_email",
        queue="emails",
        error="SMTP 550 mailbox unavailable",
        max_attempts=1,
    )
    enqueue("send_email", {"queued": True}, queue="emails")

    resp = api_client.get("/api/v1/dlq")
    assert resp.status_code == 200
    body = resp.json()
    assert len(body["results"]) == 3
    by_id = {item["id"]: item for item in body["results"]}
    assert len(by_id[str(j1.id)]["attempt_history"]) == 2
    assert [a["attempt_number"] for a in by_id[str(j1.id)]["attempt_history"]] == [1, 2]

    # Related errors for charge_card group together despite distinct invoice numbers.
    groups = body["groups"]
    charge_groups = [g for g in groups if g["task"] == "charge_card"]
    assert len(charge_groups) == 1
    assert charge_groups[0]["count"] == 2
    assert set(charge_groups[0]["job_ids"]) == {str(j1.id), str(j2.id)}

    filtered = api_client.get(
        "/api/v1/dlq",
        {"queue": "billing", "task": "charge_card", "error": "timeout"},
    )
    assert filtered.status_code == 200
    assert {item["id"] for item in filtered.json()["results"]} == {str(j1.id), str(j2.id)}

    email_only = api_client.get("/api/v1/dlq", {"queue": "emails", "error": "SMTP"})
    assert email_only.status_code == 200
    assert [item["id"] for item in email_only.json()["results"]] == [str(j3.id)]

    # Job detail endpoint also exposes complete attempt history.
    detail = api_client.get(f"/api/v1/jobs/{j1.id}")
    assert detail.status_code == 200
    assert len(detail.json()["attempt_history"]) == 2


@pytest.mark.django_db
def test_single_retry_and_selected_replay_preserve_attempts_and_allow_reexecution(
    api_client: APIClient,
) -> None:
    """Replaying resets attempts and error while preserving old Attempt records across new runs."""
    j1 = _make_dead_job("work_task", queue="default", error="boom-1", max_attempts=2)
    j2 = _make_dead_job("work_task", queue="default", error="boom-2", max_attempts=1)
    queued_job = enqueue("work_task", {"ok": True})

    # Retry j1 via POST /api/v1/jobs/{id}/retry
    retry_resp = api_client.post(f"/api/v1/jobs/{j1.id}/retry", format="json")
    assert retry_resp.status_code == 200
    data = retry_resp.json()
    assert data["state"] == JobState.QUEUED
    assert data["attempts"] == 0
    assert data["replay_count"] == 1
    assert data["last_error"] is None
    assert len(data["attempt_history"]) == 2

    # Non-dead or missing jobs reject single retry cleanly
    assert api_client.post(f"/api/v1/jobs/{j1.id}/retry", format="json").status_code == 409
    assert api_client.post(f"/api/v1/jobs/{queued_job.id}/retry", format="json").status_code == 409
    assert api_client.post(f"/api/v1/jobs/{uuid4()}/retry", format="json").status_code == 404

    # Claim replayed j1 and succeed -> generation 1 attempt 1 does NOT collide with generation 0!
    claimed = claim_jobs(["default"], worker_id="w-replay", limit=10)
    reclaimed = next(item for item in claimed if item.id == j1.id)
    assert reclaimed.attempts == 1
    assert ack_job_succeeded(j1.id, 1, result={"recovered": True}) is True

    all_attempts = list(
        Attempt.objects.filter(job_id=j1.id).order_by("generation", "attempt_number")
    )
    assert len(all_attempts) == 3
    assert [(a.generation, a.attempt_number, a.outcome) for a in all_attempts] == [
        (0, 1, AttemptOutcome.FAILED),
        (0, 2, AttemptOutcome.FAILED),
        (1, 1, AttemptOutcome.SUCCEEDED),
    ]

    # Selected replay for j2 + queued_job only replays j2
    sel_resp = api_client.post(
        "/api/v1/dlq/replay",
        {"job_ids": [str(j2.id), str(queued_job.id)]},
        format="json",
    )
    assert sel_resp.status_code == 200
    sel_data = sel_resp.json()
    assert sel_data["replayed_count"] == 1
    assert sel_data["replayed_ids"] == [str(j2.id)]
    j2.refresh_from_db()
    assert j2.state == JobState.QUEUED
    assert j2.attempts == 0
    assert j2.last_error is None


@pytest.mark.django_db
def test_bulk_filter_replay_and_validation(api_client: APIClient) -> None:
    """POST /api/v1/dlq/replay supports filter-based replay and rejects empty/ambiguous input."""
    b1 = _make_dead_job("img_resize", queue="images", error="corrupt header", max_attempts=1)
    b2 = _make_dead_job("img_resize", queue="images", error="corrupt footer", max_attempts=1)
    other = _make_dead_job("send_email", queue="emails", error="smtp fail", max_attempts=1)

    assert api_client.post("/api/v1/dlq/replay", {}, format="json").status_code == 400
    assert (
        api_client.post(
            "/api/v1/dlq/replay",
            {"job_ids": [str(b1.id)], "filters": {"queue": "images"}},
            format="json",
        ).status_code
        == 400
    )

    resp = api_client.post(
        "/api/v1/dlq/replay",
        {"filters": {"queue": "images", "task": "img_resize", "error": "corrupt"}},
        format="json",
    )
    assert resp.status_code == 200
    assert resp.json()["replayed_count"] == 2
    assert set(resp.json()["replayed_ids"]) == {str(b1.id), str(b2.id)}

    b1.refresh_from_db()
    b2.refresh_from_db()
    other.refresh_from_db()
    assert b1.state == JobState.QUEUED
    assert b2.state == JobState.QUEUED
    assert other.state == JobState.DEAD

    # Engine-level replay_job returns 'not_dead' on non-dead jobs and replays cleanly once.
    assert replay_job(other.id) == "queued"
    assert replay_job(other.id) == "not_dead"
    assert replay_dead_jobs(job_ids=[other.id]) == []
    close_old_connections()


@pytest.mark.django_db
def test_dlq_unauthorized_and_demo_read_only_replay_blocked(demo_client: APIClient) -> None:
    """Unauthenticated callers get 401; demo_readonly users can read DLQ but get 403 on replay."""
    dead = _make_dead_job("demo_task", queue="default", error="demo err", max_attempts=1)

    anon = APIClient()
    assert anon.get("/api/v1/dlq").status_code == 401
    assert (
        anon.post("/api/v1/dlq/replay", {"job_ids": [str(dead.id)]}, format="json").status_code
        == 401
    )
    assert anon.post(f"/api/v1/jobs/{dead.id}/retry", format="json").status_code == 401

    assert demo_client.get("/api/v1/dlq").status_code == 200
    assert (
        demo_client.post(
            "/api/v1/dlq/replay", {"job_ids": [str(dead.id)]}, format="json"
        ).status_code
        == 403
    )
    assert demo_client.post(f"/api/v1/jobs/{dead.id}/retry", format="json").status_code == 403

    dead.refresh_from_db()
    assert dead.state == JobState.DEAD
