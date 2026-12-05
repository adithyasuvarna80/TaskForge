"""Integration tests for backend/forge/sql.py job claiming against real PostgreSQL."""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from django.db import connections

from forge.enqueue import enqueue
from forge.models import Attempt, AttemptOutcome, Job, JobState, Queue
from forge.sql import ClaimedJob, claim_jobs


@pytest.mark.django_db
def test_claim_jobs_transitions_state_sets_lease_and_creates_attempt() -> None:
    """claim_jobs atomically marks job running, increments attempts, and creates Attempt."""
    job = enqueue("send_email", {"to": "alice@example.com"}, queue="emails", priority=5)
    before = datetime.now(tz=UTC)

    claimed = claim_jobs(["emails"], worker_id="worker-1", limit=1, lease_s=30)

    assert len(claimed) == 1
    item = claimed[0]
    assert isinstance(item, ClaimedJob)
    assert item.id == job.id
    assert item.queue == "emails"
    assert item.task == "send_email"
    assert item.payload == {"to": "alice@example.com"}
    assert item.state == JobState.RUNNING
    assert item.attempts == 1
    assert item.worker_id == "worker-1"
    assert item.lease_expires_at >= before + timedelta(seconds=25)
    assert item.started_at is not None

    refreshed = Job.objects.get(id=job.id)
    assert refreshed.state == JobState.RUNNING
    assert refreshed.attempts == 1
    assert refreshed.worker_id == "worker-1"
    assert refreshed.lease_expires_at is not None
    assert refreshed.started_at is not None

    attempt = Attempt.objects.get(job_id=job.id, attempt_number=1)
    assert attempt.worker_id == "worker-1"
    assert attempt.outcome == AttemptOutcome.RUNNING
    assert attempt.attempt_number == refreshed.attempts


@pytest.mark.django_db
def test_claim_jobs_also_claims_retry_ready_jobs_and_increments_attempt() -> None:
    """A queued job with prior attempts (retry-ready) is claimed with attempt_number = attempts."""
    job = enqueue("flaky_task", {"n": 1}, queue="default", max_attempts=3)
    Job.objects.filter(id=job.id).update(attempts=1, last_error="transient")

    claimed = claim_jobs(["default"], worker_id="worker-retry", limit=1, lease_s=30)
    assert len(claimed) == 1
    assert claimed[0].attempts == 2

    attempt = Attempt.objects.get(job_id=job.id, attempt_number=2)
    assert attempt.worker_id == "worker-retry"
    assert attempt.outcome == AttemptOutcome.RUNNING


@pytest.mark.django_db
def test_claim_jobs_respects_priority_run_at_and_id_ordering() -> None:
    """Jobs are claimed in priority DESC, run_at ASC, id ASC order."""
    now = datetime.now(tz=UTC)
    low = enqueue("t", {"k": "low"}, priority=1, run_at=now - timedelta(seconds=30))
    high_later = enqueue("t", {"k": "high_later"}, priority=10, run_at=now - timedelta(seconds=5))
    high_earlier = enqueue(
        "t",
        {"k": "high_earlier"},
        priority=10,
        run_at=now - timedelta(seconds=20),
    )

    claimed = claim_jobs(["default"], worker_id="worker-prio", limit=3)
    assert [c.id for c in claimed] == [high_earlier.id, high_later.id, low.id]


@pytest.mark.django_db
def test_claim_jobs_respects_queue_subscriptions_paused_queues_and_future_run_at() -> None:
    """Paused queues, unsubscribed queues, non-queued states, and future jobs are skipped."""
    Queue.objects.create(name="paused_q", paused=True)
    Queue.objects.create(name="emails", paused=False)
    Queue.objects.create(name="other", paused=False)

    enqueue("t", {}, queue="paused_q")
    enqueue("t", {}, queue="other")
    enqueue("t", {}, queue="emails", delay_seconds=300)
    already_running = enqueue("t", {}, queue="emails")
    Job.objects.filter(id=already_running.id).update(state=JobState.RUNNING, worker_id="other-w")

    eligible = enqueue("t", {"eligible": True}, queue="emails")

    claimed = claim_jobs(["emails", "paused_q"], worker_id="worker-1", limit=10)
    assert [c.id for c in claimed] == [eligible.id]


@pytest.mark.django_db
def test_claim_jobs_skips_exhausted_queued_jobs() -> None:
    """Exhausted jobs (attempts >= max_attempts) in queued state are never claimed."""
    exhausted = enqueue("flaky_task", {"kind": "exhausted"}, queue="default", max_attempts=3)
    Job.objects.filter(id=exhausted.id).update(attempts=3)

    eligible = enqueue("flaky_task", {"kind": "eligible"}, queue="default", max_attempts=3)
    Job.objects.filter(id=eligible.id).update(attempts=2)

    claimed = claim_jobs(["default"], worker_id="worker-1", limit=10)
    assert [c.id for c in claimed] == [eligible.id]

    exhausted.refresh_from_db()
    assert exhausted.state == JobState.QUEUED
    assert exhausted.attempts == 3


@pytest.mark.django_db
def test_claim_jobs_respects_capacity_limit_and_validates_inputs() -> None:
    """claim_jobs never exceeds limit and validates worker_id, lease_s, and limit."""
    for i in range(5):
        enqueue("t", {"i": i}, queue="default")

    claimed = claim_jobs(["default"], worker_id="worker-cap", limit=2)
    assert len(claimed) == 2
    assert Job.objects.filter(state=JobState.QUEUED).count() == 3

    assert claim_jobs(["default"], worker_id="worker-cap", limit=0) == []
    assert claim_jobs([], worker_id="worker-cap", limit=5) == []

    with pytest.raises(ValueError, match="limit"):
        claim_jobs(["default"], worker_id="worker-cap", limit=-1)

    with pytest.raises(ValueError, match="lease_s"):
        claim_jobs(["default"], worker_id="worker-cap", limit=1, lease_s=0)

    with pytest.raises(ValueError, match="worker_id"):
        claim_jobs(["default"], worker_id="   ", limit=1)


@pytest.mark.django_db(transaction=True)
def test_concurrent_workers_claim_disjoint_jobs_with_no_duplicates() -> None:
    """Multiple concurrent workers using separate DB connections never claim the same job."""
    total_jobs = 30
    enqueued_ids = {enqueue("work", {"i": i}, queue="default").id for i in range(total_jobs)}

    worker_count = 6
    barrier = threading.Barrier(worker_count)

    def worker_loop(worker_idx: int) -> list[UUID]:
        claimed_ids: list[UUID] = []
        try:
            barrier.wait(timeout=10)
            while True:
                batch = claim_jobs(
                    ["default"],
                    worker_id=f"worker-{worker_idx}",
                    limit=3,
                    lease_s=30,
                )
                if not batch:
                    break
                claimed_ids.extend(item.id for item in batch)
        finally:
            connections.close_all()
        return claimed_ids

    with ThreadPoolExecutor(max_workers=worker_count) as pool:
        per_worker_claims = list(pool.map(worker_loop, range(worker_count)))

    all_claimed = [jid for batch in per_worker_claims for jid in batch]
    assert len(all_claimed) == total_jobs
    assert len(set(all_claimed)) == total_jobs
    assert set(all_claimed) == enqueued_ids
    assert Job.objects.filter(state=JobState.RUNNING).count() == total_jobs
    assert Attempt.objects.filter(outcome=AttemptOutcome.RUNNING).count() == total_jobs
