"""Integration tests for Phase 6 dashboard backend API extensions."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from django.contrib.auth import get_user_model
from django.core.cache import cache
from django.test import override_settings
from rest_framework.test import APIClient

from api.permissions import DEMO_READONLY_GROUP
from forge.enqueue import enqueue
from forge.models import Job, JobState, Queue, Worker, WorkerStatus
from forge.scheduler.service import create_schedule


@pytest.fixture(autouse=True)
def _clear_throttle_cache() -> None:
    cache.clear()


def _auth_client(username: str = "phase6_admin") -> APIClient:
    User = get_user_model()
    User.objects.create_user(username=username, password="phase6-strong-password")
    client = APIClient()
    resp = client.post(
        "/api/v1/auth/login",
        {"username": username, "password": "phase6-strong-password"},
        format="json",
    )
    assert resp.status_code == 200
    token = resp.json()["access"]
    client.credentials(HTTP_AUTHORIZATION=f"Bearer {token}")
    return client


@pytest.mark.django_db
def test_queue_pause_and_resume() -> None:
    """Admins can pause and resume queues; missing queues return 404."""
    Queue.objects.get_or_create(name="emails")
    client = _auth_client()

    pause_resp = client.post("/api/v1/queues/emails/pause", format="json")
    assert pause_resp.status_code == 200
    assert pause_resp.json()["name"] == "emails"
    assert pause_resp.json()["paused"] is True
    assert Queue.objects.get(name="emails").paused is True

    resume_resp = client.post("/api/v1/queues/emails/resume", format="json")
    assert resume_resp.status_code == 200
    assert resume_resp.json()["paused"] is False
    assert Queue.objects.get(name="emails").paused is False

    missing_resp = client.post("/api/v1/queues/nonexistent-queue/pause", format="json")
    assert missing_resp.status_code == 404


@pytest.mark.django_db
def test_jobs_search_matches_id_task_and_error() -> None:
    """GET /api/v1/jobs?search=... matches partial UUID, task name, and last_error."""
    client = _auth_client()
    job_a = enqueue("demo_tasks.send_email", {"to": "a@example.com"}, queue="emails")
    job_b = enqueue("demo_tasks.resize_image", {"image_id": "img-1", "width": 100, "height": 100})
    job_c = enqueue("demo_tasks.flaky", {"fail_until_attempt": 9})
    Job.objects.filter(pk=job_c.id).update(
        state=JobState.DEAD,
        last_error="Transient upstream gateway timeout #9821",
    )

    by_id = client.get(f"/api/v1/jobs?search={str(job_a.id)[-12:]}")
    assert by_id.status_code == 200
    assert [item["id"] for item in by_id.json()["results"]] == [str(job_a.id)]

    by_task = client.get("/api/v1/jobs?search=resize_img".replace("resize_img", "resize_image"))
    assert by_task.status_code == 200
    assert [item["id"] for item in by_task.json()["results"]] == [str(job_b.id)]

    by_err = client.get("/api/v1/jobs?search=gateway timeout")
    assert by_err.status_code == 200
    assert [item["id"] for item in by_err.json()["results"]] == [str(job_c.id)]


@pytest.mark.django_db
def test_workers_list_endpoint() -> None:
    """GET /api/v1/workers returns worker details including heartbeat and active jobs."""
    now = datetime.now(UTC)
    Worker.objects.create(
        worker_id="worker-host-a-101",
        hostname="host-a",
        pid=101,
        queues=["default", "emails"],
        concurrency=8,
        active_jobs=3,
        status=WorkerStatus.ACTIVE,
        last_heartbeat_at=now - timedelta(seconds=5),
        started_at=now - timedelta(hours=1),
    )

    client = _auth_client()
    resp = client.get("/api/v1/workers")
    assert resp.status_code == 200
    results = resp.json()["results"]
    assert len(results) == 1
    row = results[0]
    assert row["worker_id"] == "worker-host-a-101"
    assert row["hostname"] == "host-a"
    assert row["pid"] == 101
    assert row["queues"] == ["default", "emails"]
    assert row["concurrency"] == 8
    assert row["active_jobs"] == 3
    assert row["status"] == "active"
    assert row["last_heartbeat_at"] is not None
    assert row["started_at"] is not None


@pytest.mark.django_db
def test_schedule_serializer_exposes_next_three_runs() -> None:
    """Schedule endpoints return next_runs containing the next 3 UTC ISO timestamps."""
    schedule = create_schedule(
        name="every-five-min",
        cron_expression="*/5 * * * *",
        task="demo_tasks.send_email",
        queue="emails",
        payload={"to": "ops@example.com"},
        enabled=True,
    )
    client = _auth_client()

    list_resp = client.get("/api/v1/schedules")
    assert list_resp.status_code == 200
    next_runs = list_resp.json()["results"][0]["next_runs"]
    assert len(next_runs) == 3

    parsed = [datetime.fromisoformat(ts.replace("Z", "+00:00")) for ts in next_runs]
    assert parsed[0] < parsed[1] < parsed[2]
    assert parsed[1] - parsed[0] == timedelta(minutes=5)
    assert parsed[2] - parsed[1] == timedelta(minutes=5)

    detail_resp = client.get(f"/api/v1/schedules/{schedule.id}")
    assert detail_resp.status_code == 200
    assert len(detail_resp.json()["next_runs"]) == 3


@pytest.mark.django_db
@override_settings(TASKFORGE_ENABLE_DEMO=True)
def test_demo_login_and_permissions() -> None:
    """Demo login returns demo JWT tokens and keeps destructive routes 403 Forbidden."""
    client = APIClient()
    login_resp = client.post("/api/v1/auth/demo-login", format="json")
    assert login_resp.status_code == 200
    body = login_resp.json()
    assert body["user"]["username"] == "demo_viewer"
    assert body["user"]["is_demo"] is True

    User = get_user_model()
    demo_user = User.objects.get(username="demo_viewer")
    assert not demo_user.has_usable_password()
    assert demo_user.groups.filter(name=DEMO_READONLY_GROUP).exists()

    client.credentials(HTTP_AUTHORIZATION=f"Bearer {body['access']}")
    assert client.get("/api/v1/workers").status_code == 200
    assert client.get("/api/v1/queues").status_code == 200

    # Destructive actions stay strictly forbidden for demo users
    Queue.objects.get_or_create(name="default")
    job = enqueue("demo_tasks.send_email", {"to": "demo@example.com"})
    assert client.post("/api/v1/queues/default/pause", format="json").status_code == 403
    assert client.post(f"/api/v1/jobs/{job.id}/cancel", format="json").status_code == 403
    assert (
        client.post(
            "/api/v1/dlq/replay",
            {"filters": {"all": True}},
            format="json",
        ).status_code
        == 403
    )
    assert (
        client.post(
            "/api/v1/schedules",
            {
                "name": "blocked-schedule",
                "cron_expression": "* * * * *",
                "task": "demo_tasks.send_email",
            },
            format="json",
        ).status_code
        == 403
    )
    assert client.post("/api/v1/api-keys", {"name": "blocked"}, format="json").status_code == 403


@pytest.mark.django_db
@override_settings(TASKFORGE_ENABLE_DEMO=False)
def test_demo_login_and_burst_disabled_when_flag_false() -> None:
    """Demo login and burst return 403 when TASKFORGE_ENABLE_DEMO is disabled."""
    anon = APIClient()
    assert anon.post("/api/v1/auth/demo-login", format="json").status_code == 403

    admin_client = _auth_client()
    assert admin_client.post("/api/v1/demo/burst", format="json").status_code == 403


@pytest.mark.django_db
@override_settings(TASKFORGE_ENABLE_DEMO=True)
def test_demo_burst_enqueues_500_mixed_jobs_for_demo_user() -> None:
    """Demo user can trigger the curated 500-job mixed burst across task types."""
    anon = APIClient()
    assert anon.post("/api/v1/demo/burst", format="json").status_code == 401

    login_resp = anon.post("/api/v1/auth/demo-login", format="json")
    assert login_resp.status_code == 200
    demo_client = APIClient()
    demo_client.credentials(HTTP_AUTHORIZATION=f"Bearer {login_resp.json()['access']}")

    burst_resp = demo_client.post("/api/v1/demo/burst", format="json")
    assert burst_resp.status_code == 201
    data = burst_resp.json()
    assert data["enqueued_count"] == 500
    assert data["breakdown"]["succeeded_tasks"] > 0
    assert data["breakdown"]["failing_tasks"] > 0
    assert data["breakdown"]["delayed_tasks"] > 0
    assert data["breakdown"]["slow_tasks"] > 0
    assert Job.objects.count() == 500
