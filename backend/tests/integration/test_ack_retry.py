"""Integration and unit tests for retry backoff and fenced job acknowledgements."""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import pytest
from django.db import connections

from forge.enqueue import enqueue
from forge.models import Attempt, AttemptOutcome, Job, JobState
from forge.sql import (
    ack_job_cancelled,
    ack_job_failed,
    ack_job_succeeded,
    claim_jobs,
    compute_retry_delay_s,
    is_job_cancel_requested,
)


def test_compute_retry_delay_s_exponential_backoff_and_cap() -> None:
    """compute_retry_delay_s uses min(3600, 2 * 2**(attempt - 1)) with full jitter."""
    assert compute_retry_delay_s(1, rng=lambda lo, hi: hi) == 2.0
    assert compute_retry_delay_s(2, rng=lambda lo, hi: hi) == 4.0
    assert compute_retry_delay_s(3, rng=lambda lo, hi: hi) == 8.0
    assert compute_retry_delay_s(11, rng=lambda lo, hi: hi) == 2048.0
    assert compute_retry_delay_s(12, rng=lambda lo, hi: hi) == 3600.0
    assert compute_retry_delay_s(20, rng=lambda lo, hi: hi) == 3600.0
    assert compute_retry_delay_s(3, rng=lambda lo, hi: lo) == 0.0

    for attempt in range(1, 15):
        ceiling = min(3600.0, 2.0 * (2 ** (attempt - 1)))
        delay = compute_retry_delay_s(attempt)
        assert 0.0 <= delay <= ceiling

    with pytest.raises(ValueError, match="attempt"):
        compute_retry_delay_s(0)


@pytest.mark.django_db
def test_ack_job_succeeded_records_result_timestamps_and_duration() -> None:
    """ack_job_succeeded transitions job to succeeded and updates Attempt with duration_ms."""
    job = enqueue("send_email", {"to": "a@example.com"})
    claimed = claim_jobs(["default"], worker_id="worker-1", limit=1)
    assert len(claimed) == 1

    ok = ack_job_succeeded(job.id, 1, result={"message_id": "msg-123"})
    assert ok is True

    job.refresh_from_db()
    assert job.state == JobState.SUCCEEDED
    assert job.result == {"message_id": "msg-123"}
    assert job.finished_at is not None
    assert job.worker_id is None
    assert job.lease_expires_at is None
    assert job.last_error is None

    attempt = Attempt.objects.get(job_id=job.id, attempt_number=1)
    assert attempt.outcome == AttemptOutcome.SUCCEEDED
    assert attempt.finished_at is not None
    assert attempt.duration_ms is not None
    assert attempt.duration_ms >= 0


@pytest.mark.django_db
def test_ack_job_failed_retries_with_backoff_until_max_attempts_exhausted() -> None:
    """Retryable failures reschedule until max_attempts, then transition to dead."""
    job = enqueue("flaky", {"n": 1}, max_attempts=2)

    # Attempt 1 -> retryable failure -> queued with backoff
    claimed1 = claim_jobs(["default"], worker_id="worker-1", limit=1)
    assert len(claimed1) == 1
    before_fail = datetime.now(tz=UTC)

    state1 = ack_job_failed(
        job.id,
        1,
        error="connection reset",
        traceback_text="Traceback...",
        retry_delay_s=45.0,
    )
    assert state1 == JobState.QUEUED

    job.refresh_from_db()
    assert job.state == JobState.QUEUED
    assert job.attempts == 1
    assert job.last_error == "connection reset"
    assert job.worker_id is None
    assert job.lease_expires_at is None
    assert job.finished_at is None
    assert job.run_at >= before_fail + timedelta(seconds=40)

    attempt1 = Attempt.objects.get(job_id=job.id, attempt_number=1)
    assert attempt1.outcome == AttemptOutcome.FAILED
    assert attempt1.error == "connection reset"
    assert attempt1.traceback == "Traceback..."
    assert attempt1.retry_delay_s == 45.0
    assert attempt1.finished_at is not None
    assert attempt1.duration_ms is not None
    assert attempt1.duration_ms >= 0

    # Make retry-ready and run attempt 2 -> exhausted -> dead
    Job.objects.filter(id=job.id).update(run_at=datetime.now(tz=UTC) - timedelta(seconds=1))
    claimed2 = claim_jobs(["default"], worker_id="worker-2", limit=1)
    assert len(claimed2) == 1
    assert claimed2[0].attempts == 2

    state2 = ack_job_failed(
        job.id,
        2,
        error="still failing",
        traceback_text="Traceback 2...",
        retry_delay_s=10.0,
    )
    assert state2 == JobState.DEAD

    job.refresh_from_db()
    assert job.state == JobState.DEAD
    assert job.attempts == 2
    assert job.last_error == "still failing"
    assert job.finished_at is not None
    assert job.worker_id is None
    assert job.lease_expires_at is None

    attempt2 = Attempt.objects.get(job_id=job.id, attempt_number=2)
    assert attempt2.outcome == AttemptOutcome.FAILED
    assert attempt2.retry_delay_s is None
    assert Attempt.objects.filter(job_id=job.id).count() == 2


@pytest.mark.django_db
def test_ack_job_failed_permanent_transitions_directly_to_dead() -> None:
    """Permanent failure moves a job straight to dead even when attempts remain."""
    job = enqueue("send_email", {"to": "bad"}, max_attempts=5)
    claim_jobs(["default"], worker_id="worker-1", limit=1)

    new_state = ack_job_failed(
        job.id,
        1,
        error="invalid address",
        permanent=True,
    )
    assert new_state == JobState.DEAD

    job.refresh_from_db()
    assert job.state == JobState.DEAD
    assert job.attempts == 1
    assert job.finished_at is not None
    assert job.last_error == "invalid address"

    attempt = Attempt.objects.get(job_id=job.id, attempt_number=1)
    assert attempt.outcome == AttemptOutcome.FAILED
    assert attempt.retry_delay_s is None


@pytest.mark.django_db
def test_ack_job_cancelled_and_cancel_requested_check() -> None:
    """ack_job_cancelled transitions running job to cancelled and updates Attempt."""
    job = enqueue("slow", {})
    assert is_job_cancel_requested(job.id) is False

    claim_jobs(["default"], worker_id="worker-1", limit=1)
    Job.objects.filter(id=job.id).update(cancel_requested=True)
    assert is_job_cancel_requested(job.id) is True

    assert ack_job_cancelled(job.id, 1) is True

    job.refresh_from_db()
    assert job.state == JobState.CANCELLED
    assert job.finished_at is not None
    assert job.worker_id is None
    assert job.lease_expires_at is None

    attempt = Attempt.objects.get(job_id=job.id, attempt_number=1)
    assert attempt.outcome == AttemptOutcome.CANCELLED
    assert attempt.finished_at is not None
    assert attempt.duration_ms is not None


@pytest.mark.django_db
def test_stale_ack_and_terminal_state_protection() -> None:
    """Stale attempt numbers and terminal states are rejected without mutating job or attempt."""
    job = enqueue("work", {}, max_attempts=3)
    claim_jobs(["default"], worker_id="worker-1", limit=1)

    # Simulate lease loss + re-claim by worker-2 as attempt 2
    Job.objects.filter(id=job.id).update(
        state=JobState.QUEUED,
        worker_id=None,
        lease_expires_at=None,
    )
    Attempt.objects.filter(job_id=job.id, attempt_number=1).update(outcome=AttemptOutcome.LOST)
    claim_jobs(["default"], worker_id="worker-2", limit=1)

    # Stale worker-1 (attempt 1) tries to succeed, fail, or cancel -> all fenced!
    assert ack_job_succeeded(job.id, 1, result={"stale": True}) is False
    assert ack_job_failed(job.id, 1, error="stale error", permanent=True) == "fenced"
    assert ack_job_cancelled(job.id, 1) is False

    job.refresh_from_db()
    assert job.state == JobState.RUNNING
    assert job.attempts == 2
    assert job.worker_id == "worker-2"
    assert job.result is None
    assert job.last_error is None
    assert Attempt.objects.get(job_id=job.id, attempt_number=1).outcome == AttemptOutcome.LOST
    assert Attempt.objects.get(job_id=job.id, attempt_number=2).outcome == AttemptOutcome.RUNNING

    # Terminal state protection: once succeeded, further acks are fenced
    assert ack_job_succeeded(job.id, 2, result={"winner": True}) is True
    assert ack_job_succeeded(job.id, 2, result={"overwrite": True}) is False
    assert ack_job_failed(job.id, 2, error="late failure", permanent=True) == "fenced"
    assert ack_job_cancelled(job.id, 2) is False

    job.refresh_from_db()
    assert job.state == JobState.SUCCEEDED
    assert job.result == {"winner": True}
    assert Attempt.objects.get(job_id=job.id, attempt_number=2).outcome == AttemptOutcome.SUCCEEDED


@pytest.mark.django_db(transaction=True)
def test_concurrent_acknowledgements_allow_exactly_one_winner() -> None:
    """Two threads racing to acknowledge the same running attempt yield exactly one winner."""
    job = enqueue("work", {})
    claim_jobs(["default"], worker_id="worker-1", limit=1)

    barrier = threading.Barrier(2)

    def try_ack(idx: int) -> bool:
        try:
            barrier.wait(timeout=10)
            return ack_job_succeeded(job.id, 1, result={"thread": idx})
        finally:
            connections.close_all()

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(try_ack, [1, 2]))

    assert results.count(True) == 1
    assert results.count(False) == 1

    job.refresh_from_db()
    assert job.state == JobState.SUCCEEDED
    assert Attempt.objects.get(job_id=job.id, attempt_number=1).outcome == AttemptOutcome.SUCCEEDED
