"""Integration tests for PostgreSQL data models, constraints, and indexes."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from django.contrib.auth import get_user_model
from django.db import IntegrityError, connection, transaction
from django.utils import timezone

from api.models import APIKey
from forge.models import (
    Attempt,
    AttemptOutcome,
    Job,
    JobState,
    Queue,
    Schedule,
    Worker,
    WorkerStatus,
)


@pytest.mark.django_db
def test_job_required_fields_and_utc_defaults() -> None:
    """Job exposes all required fields with UTC-aware timestamps and safe defaults."""
    expected_fields = {
        "id",
        "queue",
        "task",
        "payload",
        "state",
        "priority",
        "run_at",
        "attempts",
        "max_attempts",
        "timeout_s",
        "idempotency_key",
        "worker_id",
        "lease_expires_at",
        "last_error",
        "result",
        "cancel_requested",
        "created_at",
        "started_at",
        "finished_at",
    }
    actual_fields = {f.name for f in Job._meta.concrete_fields}
    assert expected_fields.issubset(actual_fields)

    queue = Queue.objects.create(name="emails")
    job = Job.objects.create(queue=queue, task="send_email", payload={"to": "a@example.com"})

    assert job.id.version == 7
    assert job.state == JobState.QUEUED
    assert job.attempts == 0
    assert job.max_attempts == 3
    assert job.timeout_s == 300
    assert job.cancel_requested is False
    assert job.created_at.tzinfo is not None
    assert job.created_at.utcoffset() == timedelta(0)
    assert job.run_at.tzinfo is not None
    assert job.run_at.utcoffset() == timedelta(0)


@pytest.mark.django_db
def test_queue_job_attempt_relationships() -> None:
    """Queue protects jobs from deletion; Job cascades to Attempt records."""
    queue = Queue.objects.create(name="images")
    job = Job.objects.create(queue=queue, task="resize_image", payload={"width": 800})
    attempt = Attempt.objects.create(
        job=job,
        attempt_number=1,
        worker_id="worker-1",
        outcome=AttemptOutcome.SUCCEEDED,
        duration_ms=42,
    )

    assert list(queue.jobs.all()) == [job]
    assert list(job.attempt_records.all()) == [attempt]

    with pytest.raises(IntegrityError):
        with transaction.atomic():
            queue.delete()

    job.delete()
    assert Attempt.objects.filter(pk=attempt.pk).count() == 0


@pytest.mark.django_db
def test_job_postgres_check_constraints() -> None:
    """PostgreSQL check constraints reject invalid state and invalid numeric bounds."""
    queue = Queue.objects.create(name="default")

    with pytest.raises(IntegrityError):
        with transaction.atomic():
            Job.objects.create(queue=queue, task="t", state="bogus")

    with pytest.raises(IntegrityError):
        with transaction.atomic():
            Job.objects.create(queue=queue, task="t", max_attempts=0)

    with pytest.raises(IntegrityError):
        with transaction.atomic():
            Job.objects.create(queue=queue, task="t", timeout_s=0)

    with pytest.raises(IntegrityError):
        with transaction.atomic():
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO forge_job (
                        id, queue, task, payload, state, priority, run_at,
                        attempts, max_attempts, timeout_s, cancel_requested, created_at
                    )
                    VALUES (gen_random_uuid(), 'default', 't', '{}'::jsonb, 'queued',
                            0, NOW(), -1, 3, 300, FALSE, NOW())
                    """
                )


@pytest.mark.django_db
def test_attempt_and_worker_postgres_constraints() -> None:
    """PostgreSQL enforces Attempt, Worker, and Queue check/unique constraints."""
    queue = Queue.objects.create(name="checks")
    job = Job.objects.create(queue=queue, task="demo")

    Attempt.objects.create(job=job, attempt_number=1, worker_id="w1")

    # Duplicate (job, attempt_number) rejected
    with pytest.raises(IntegrityError):
        with transaction.atomic():
            Attempt.objects.create(job=job, attempt_number=1, worker_id="w2")

    # Invalid outcome rejected
    with pytest.raises(IntegrityError):
        with transaction.atomic():
            Attempt.objects.create(job=job, attempt_number=2, worker_id="w1", outcome="invalid")

    # attempt_number >= 1 enforced
    with pytest.raises(IntegrityError):
        with transaction.atomic():
            Attempt.objects.create(job=job, attempt_number=0, worker_id="w1")

    # negative retry_delay_s rejected
    with pytest.raises(IntegrityError):
        with transaction.atomic():
            Attempt.objects.create(
                job=job,
                attempt_number=2,
                worker_id="w1",
                retry_delay_s=-0.5,
            )

    # Worker active_jobs <= concurrency and valid status enforced
    with pytest.raises(IntegrityError):
        with transaction.atomic():
            Worker.objects.create(
                worker_id="w-bad-1",
                hostname="host",
                pid=100,
                queues=["checks"],
                concurrency=2,
                active_jobs=3,
            )

    with pytest.raises(IntegrityError):
        with transaction.atomic():
            Worker.objects.create(
                worker_id="w-bad-2",
                hostname="host",
                pid=100,
                queues=["checks"],
                concurrency=2,
                status="unknown",
            )

    worker = Worker.objects.create(
        worker_id="w-ok",
        hostname="host",
        pid=100,
        queues=["checks"],
        concurrency=4,
        active_jobs=1,
        status=WorkerStatus.ACTIVE,
    )
    assert worker.queues == ["checks"]


@pytest.mark.django_db
def test_job_idempotency_unique_index_semantics() -> None:
    """Unique (queue, idempotency_key) allows NULLs and cross-queue reuse."""
    q1 = Queue.objects.create(name="q1")
    q2 = Queue.objects.create(name="q2")

    Job.objects.create(queue=q1, task="t", idempotency_key="same-key")
    Job.objects.create(queue=q2, task="t", idempotency_key="same-key")
    Job.objects.create(queue=q1, task="t", idempotency_key=None)
    Job.objects.create(queue=q1, task="t", idempotency_key=None)

    with pytest.raises(IntegrityError):
        with transaction.atomic():
            Job.objects.create(queue=q1, task="t", idempotency_key="same-key")


@pytest.mark.django_db
def test_required_postgres_indexes_exist() -> None:
    """Verify required partial and composite indexes exist in pg_indexes."""
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT indexname, indexdef
            FROM pg_indexes
            WHERE tablename IN ('forge_job', 'forge_schedule')
            """
        )
        indexes = {name: definition for name, definition in cursor.fetchall()}

    assert "idx_job_ready" in indexes
    assert "WHERE ((state)::text = 'queued'::text)" in indexes["idx_job_ready"]

    assert "idx_job_running_lease" in indexes
    assert "WHERE ((state)::text = 'running'::text)" in indexes["idx_job_running_lease"]

    assert "uq_job_queue_idempotency" in indexes
    assert "UNIQUE INDEX" in indexes["uq_job_queue_idempotency"]
    assert "WHERE (idempotency_key IS NOT NULL)" in indexes["uq_job_queue_idempotency"]

    assert "idx_job_state_created" in indexes
    assert "idx_schedule_due" in indexes
    assert "WHERE enabled" in indexes["idx_schedule_due"]


@pytest.mark.django_db
def test_schedule_and_apikey_models() -> None:
    """Schedule and APIKey persist relationships, constraints, and UTC timestamps."""
    queue = Queue.objects.create(name="scheduled")
    schedule = Schedule.objects.create(
        name="nightly-digest",
        cron_expression="0 0 * * *",
        task="send_digest",
        queue=queue,
        next_run_at=datetime.now(tz=UTC) + timedelta(hours=1),
    )
    assert schedule.enabled is True

    User = get_user_model()
    user = User.objects.create_user(username="alice", password="strong-test-password-123")
    api_key = APIKey.objects.create(
        name="orders-service",
        prefix="tf_live_abcd1234",
        key_hash="a" * 64,
        created_by=user,
    )
    assert api_key.created_at <= timezone.now()
    assert api_key.revoked_at is None

    user.delete()
    api_key.refresh_from_db()
    assert api_key.created_by is None
