"""Integration tests for delayed execution, schedule CRUD, and advisory-lock scheduler."""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from django.contrib.auth import get_user_model
from django.contrib.auth.models import Group
from django.db import close_old_connections
from rest_framework.test import APIClient

from api.auth import generate_api_key
from api.permissions import DEMO_READONLY_GROUP
from forge.enqueue import enqueue
from forge.models import Job, Schedule
from forge.scheduler.leader import AdvisoryLockElector, SchedulerService
from forge.scheduler.service import create_schedule, delete_schedule, update_schedule
from forge.sql import claim_jobs


@pytest.fixture
def sched_client(db: None) -> APIClient:
    user_model = get_user_model()
    user = user_model.objects.create_user(username="sched_user", password="test-password-123")
    _, raw_key = generate_api_key(name="sched-key", created_by=user)
    client = APIClient()
    client.credentials(HTTP_AUTHORIZATION=f"Bearer {raw_key}")
    return client


@pytest.fixture
def demo_sched_client(db: None) -> APIClient:
    user_model = get_user_model()
    user = user_model.objects.create_user(username="sched_demo", password="test-password-123")
    group, _ = Group.objects.get_or_create(name=DEMO_READONLY_GROUP)
    user.groups.add(group)
    _, raw_key = generate_api_key(name="sched-demo-key", created_by=user)
    client = APIClient()
    client.credentials(HTTP_AUTHORIZATION=f"Bearer {raw_key}")
    return client


@pytest.mark.django_db
def test_delayed_job_is_not_claimed_before_run_at_and_claims_once_due() -> None:
    """enqueue(delay_seconds=...) withholds claiming until run_at <= clock_timestamp()."""
    delayed = enqueue("send_email", {"delayed": True}, delay_seconds=30.0)
    assert claim_jobs(["default"], worker_id="w-delay", limit=5) == []

    Job.objects.filter(pk=delayed.pk).update(run_at=datetime.now(tz=UTC) - timedelta(seconds=1))
    claimed = claim_jobs(["default"], worker_id="w-delay", limit=5)
    assert [item.id for item in claimed] == [delayed.id]


@pytest.mark.django_db
def test_schedule_crud_and_api_permissions(
    sched_client: APIClient,
    demo_sched_client: APIClient,
) -> None:
    """Schedules support create, list, update (recomputing next_run_at), delete, and auth."""
    # Direct service CRUD
    created = create_schedule(
        name="nightly-cleanup",
        cron_expression="0 2 * * *",
        task="cleanup_tmp",
        queue="maintenance",
        payload={"days": 7},
    )
    assert created.next_run_at > datetime.now(tz=UTC)
    assert created.last_run_at is None

    updated = update_schedule(created.id, cron_expression="*/10 * * * *", enabled=False)
    assert updated.cron_expression == "*/10 * * * *"
    assert updated.enabled is False

    delete_schedule(created.id)
    assert not Schedule.objects.filter(pk=created.id).exists()

    # REST API CRUD + permission checks
    create_resp = sched_client.post(
        "/api/v1/schedules",
        {
            "name": "every-minute-report",
            "cron_expression": "* * * * *",
            "task": "send_email",
            "queue": "emails",
            "payload": {"report": "daily"},
        },
        format="json",
    )
    assert create_resp.status_code == 201
    sched_id = create_resp.json()["id"]

    assert (
        sched_client.post(
            "/api/v1/schedules",
            {"name": "bad-cron", "cron_expression": "99 99 * * *", "task": "send_email"},
            format="json",
        ).status_code
        == 400
    )

    assert demo_sched_client.get("/api/v1/schedules").status_code == 200
    assert (
        demo_sched_client.post(
            "/api/v1/schedules",
            {"name": "blocked", "cron_expression": "* * * * *", "task": "send_email"},
            format="json",
        ).status_code
        == 403
    )
    assert (
        demo_sched_client.patch(
            f"/api/v1/schedules/{sched_id}", {"enabled": False}, format="json"
        ).status_code
        == 403
    )
    assert demo_sched_client.delete(f"/api/v1/schedules/{sched_id}").status_code == 403

    patch_resp = sched_client.patch(
        f"/api/v1/schedules/{sched_id}",
        {"cron_expression": "*/5 * * * *", "enabled": True},
        format="json",
    )
    assert patch_resp.status_code == 200
    assert patch_resp.json()["cron_expression"] == "*/5 * * * *"

    assert sched_client.delete(f"/api/v1/schedules/{sched_id}").status_code == 204
    assert sched_client.get(f"/api/v1/schedules/{uuid4()}").status_code == 404


@pytest.mark.django_db(transaction=True)
def test_concurrent_schedulers_elect_single_leader_and_fail_over_on_death() -> None:
    """Two+ schedulers contend via pg_try_advisory_lock; only leader fires due schedules once."""
    lock_id = 91827364501
    due_at = datetime.now(tz=UTC) - timedelta(seconds=5)
    sched = create_schedule(
        name=f"concurrent-cron-{uuid4().hex[:6]}",
        cron_expression="*/5 * * * *",
        task="send_email",
        queue="emails",
        payload={"tick": 1},
        next_run_at=due_at,
    )

    s1 = SchedulerService(lock_id=lock_id, poll_interval_s=0.05)
    s2 = SchedulerService(lock_id=lock_id, poll_interval_s=0.05)
    s3 = SchedulerService(lock_id=lock_id, poll_interval_s=0.05)

    try:
        barrier = threading.Barrier(3)

        def _tick(svc: SchedulerService) -> tuple[bool, int]:
            close_old_connections()
            try:
                barrier.wait(timeout=5.0)
                fired = svc.run_once()
                return svc.is_leader, fired
            finally:
                close_old_connections()

        with ThreadPoolExecutor(max_workers=3) as pool:
            results = list(pool.map(_tick, (s1, s2, s3)))

        leaders = [
            svc for svc, (is_leader, _) in zip((s1, s2, s3), results, strict=True) if is_leader
        ]
        standbys = [svc for svc in (s1, s2, s3) if svc not in leaders]
        assert len(leaders) == 1
        assert sum(fired for _, fired in results) == 1

        sched.refresh_from_db()
        assert sched.last_run_at is not None
        assert sched.next_run_at > datetime.now(tz=UTC)
        assert Job.objects.filter(task="send_email", queue_id="emails").count() == 1

        # Calling run_once again on the same tick does not double-fire.
        assert leaders[0].run_once() == 0
        assert Job.objects.filter(task="send_email", queue_id="emails").count() == 1

        # Simulate leader death (abruptly drop dedicated advisory-lock connection without unlock).
        leader_elector = leaders[0].elector
        assert isinstance(leader_elector, AdvisoryLockElector)
        leader_elector.simulate_connection_loss()
        assert leaders[0].is_leader is False

        # Standby acquires leadership and fires a newly due schedule tick.
        Schedule.objects.filter(pk=sched.pk).update(
            next_run_at=datetime.now(tz=UTC) - timedelta(seconds=1)
        )
        acquired = False
        fired_failover = 0
        for _ in range(10):
            for standby in standbys:
                fired_failover += standby.run_once()
                if standby.is_leader:
                    acquired = True
            if acquired:
                break
            time.sleep(0.05)

        assert acquired is True
        assert fired_failover == 1
        assert Job.objects.filter(task="send_email", queue_id="emails").count() == 2
    finally:
        s1.stop(wait=False)
        s2.stop(wait=False)
        s3.stop(wait=False)
        Job.objects.all().delete()
        Schedule.objects.all().delete()
