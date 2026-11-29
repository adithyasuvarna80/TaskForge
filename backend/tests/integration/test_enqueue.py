"""Integration tests for backend/forge/enqueue.py against real PostgreSQL."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta, timezone

import pytest
from django.db import close_old_connections, transaction

from forge.enqueue import enqueue
from forge.models import Job, JobState, Queue


@pytest.mark.django_db
def test_normal_enqueue() -> None:
    """enqueue() persists a queued Job with UTC timestamps and default queue."""
    job = enqueue("send_email", {"to": "buyer@example.com"}, priority=5)

    assert job.id.version == 7
    assert job.queue_id == "default"
    assert job.task == "send_email"
    assert job.payload == {"to": "buyer@example.com"}
    assert job.state == JobState.QUEUED
    assert job.priority == 5
    assert job.attempts == 0
    assert job.created_at.utcoffset() == timedelta(0)
    assert job.run_at.utcoffset() == timedelta(0)


@pytest.mark.django_db
def test_enqueue_applies_queue_defaults() -> None:
    """enqueue() inherits priority, max_attempts, and timeout_s from Queue defaults."""
    Queue.objects.create(
        name="emails",
        default_priority=10,
        default_max_attempts=7,
        default_timeout_s=90,
    )

    defaulted = enqueue("send_email", {"id": 1}, queue="emails")
    assert defaulted.priority == 10
    assert defaulted.max_attempts == 7
    assert defaulted.timeout_s == 90

    overridden = enqueue(
        "send_email",
        {"id": 2},
        queue="emails",
        priority=1,
        max_attempts=2,
        timeout_s=30,
    )
    assert overridden.priority == 1
    assert overridden.max_attempts == 2
    assert overridden.timeout_s == 30


@pytest.mark.django_db
def test_enqueue_delayed_execution() -> None:
    """enqueue() supports UTC-normalized run_at and delay_seconds."""
    plus_two = timezone(timedelta(hours=2))
    target_local = datetime.now(tz=plus_two) + timedelta(minutes=15)

    job_run_at = enqueue("send_email", {"kind": "scheduled"}, run_at=target_local)
    assert job_run_at.run_at.utcoffset() == timedelta(0)
    assert abs((job_run_at.run_at - target_local.astimezone(UTC)).total_seconds()) < 1

    before = datetime.now(tz=UTC)
    job_delay = enqueue("send_email", {"kind": "delayed"}, delay_seconds=120)
    assert job_delay.run_at >= before + timedelta(seconds=119)


@pytest.mark.django_db
def test_duplicate_enqueue_returns_existing_job_unmodified() -> None:
    """Duplicate (queue, idempotency_key) returns existing Job without modifying it."""
    first = enqueue(
        "send_email",
        {"to": "first@example.com"},
        queue="emails",
        priority=5,
        idempotency_key="order-1042",
    )
    second = enqueue(
        "different_task",
        {"to": "mutated@example.com"},
        queue="emails",
        priority=99,
        idempotency_key="order-1042",
    )

    assert second.id == first.id
    assert second.task == "send_email"
    assert second.payload == {"to": "first@example.com"}
    assert second.priority == 5
    assert Job.objects.filter(queue_id="emails", idempotency_key="order-1042").count() == 1


@pytest.mark.django_db
def test_different_queues_with_same_idempotency_key() -> None:
    """The same idempotency_key in different queues produces separate jobs."""
    email_job = enqueue("send_email", {"id": 1}, queue="emails", idempotency_key="req-42")
    sms_job = enqueue("send_sms", {"id": 1}, queue="sms", idempotency_key="req-42")

    assert email_job.id != sms_job.id
    assert Job.objects.filter(idempotency_key="req-42").count() == 2


@pytest.mark.django_db
def test_null_idempotency_key_allows_multiple_jobs() -> None:
    """Multiple jobs without an idempotency key never collide."""
    first = enqueue("send_email", {"n": 1}, queue="default", idempotency_key=None)
    second = enqueue("send_email", {"n": 2}, queue="default", idempotency_key=None)

    assert first.id != second.id
    assert Job.objects.filter(queue_id="default", idempotency_key__isnull=True).count() == 2


@pytest.mark.django_db
def test_invalid_inputs_rejected() -> None:
    """enqueue() rejects invalid task names, payloads, datetimes, and keys."""
    with pytest.raises(ValueError):
        enqueue("   ", {"ok": True})

    with pytest.raises((TypeError, ValueError)):
        enqueue("send_email", ["not", "a", "dict"])  # type: ignore[arg-type]

    with pytest.raises(ValueError):
        enqueue("send_email", {"bad": float("nan")})

    with pytest.raises((TypeError, ValueError)):
        enqueue("send_email", {"bad": object()})

    with pytest.raises(ValueError):
        enqueue("send_email", {}, run_at=datetime(2026, 1, 1, 12, 0, 0))

    with pytest.raises(ValueError):
        enqueue(
            "send_email",
            {},
            run_at=datetime.now(tz=UTC),
            delay_seconds=10,
        )

    with pytest.raises(ValueError):
        enqueue("send_email", {}, delay_seconds=-1)

    with pytest.raises(ValueError):
        enqueue("send_email", {}, idempotency_key="")


@pytest.mark.django_db(transaction=True)
def test_concurrent_duplicate_submissions_20_threads() -> None:
    """20 threads submitting the same (queue, key) on a new queue create exactly 1 job."""
    queue_name = "concurrent-emails"
    key = "burst-order-9001"

    def submit(idx: int) -> str:
        close_old_connections()
        try:
            job = enqueue(
                "send_email",
                {"thread": idx},
                queue=queue_name,
                idempotency_key=key,
            )
            return str(job.id)
        finally:
            close_old_connections()

    with ThreadPoolExecutor(max_workers=20) as pool:
        returned_ids = list(pool.map(submit, range(20)))

    assert len(returned_ids) == 20
    assert len(set(returned_ids)) == 1
    assert Queue.objects.filter(name=queue_name).count() == 1
    assert Job.objects.filter(queue_id=queue_name, idempotency_key=key).count() == 1


@pytest.mark.django_db(transaction=True)
def test_enqueue_transaction_rollback() -> None:
    """Rolling back an outer atomic block rolls back the enqueued Job."""
    with pytest.raises(RuntimeError, match="abort"):
        with transaction.atomic():
            enqueue("send_email", {"tx": "rollback"}, queue="tx-queue", idempotency_key="tx-1")
            raise RuntimeError("abort")

    assert Job.objects.filter(idempotency_key="tx-1").count() == 0
