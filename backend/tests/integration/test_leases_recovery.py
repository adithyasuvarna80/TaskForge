"""Integration tests for heartbeats, lease reaping, fencing, and graceful shutdown."""

from __future__ import annotations

import os
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import patch
from uuid import UUID

import pytest
from django.db import DatabaseError, connections

from forge.enqueue import enqueue
from forge.models import Attempt, AttemptOutcome, Job, JobState, Worker, WorkerStatus
from forge.registry import JobContext, task
from forge.sql import (
    ack_job_failed,
    ack_job_succeeded,
    claim_jobs,
    extend_job_lease,
    extend_worker_job_leases,
    reap_expired_leases,
    register_worker,
    release_job_on_shutdown,
    set_worker_status,
    update_worker_heartbeat,
)
from forge.worker.heartbeat import ActiveJobTracker, HeartbeatService, LeaseReaperService
from forge.worker.runner import WorkerRunner
from forge.worker.shutdown import ShutdownCoordinator


@pytest.mark.django_db
def test_worker_registration_heartbeat_and_status_transitions() -> None:
    """Worker row registers active, updates heartbeat/active_jobs, drains, and goes offline."""
    register_worker(
        "worker-hb-1",
        hostname="host-a",
        pid=os.getpid(),
        queues=["emails", "default"],
        concurrency=4,
    )
    worker = Worker.objects.get(worker_id="worker-hb-1")
    assert worker.status == WorkerStatus.ACTIVE
    assert worker.concurrency == 4
    assert worker.active_jobs == 0
    assert worker.queues == ["emails", "default"]
    first_hb = worker.last_heartbeat_at

    assert update_worker_heartbeat("worker-hb-1", active_jobs=2) is True
    worker.refresh_from_db()
    assert worker.active_jobs == 2
    assert worker.last_heartbeat_at >= first_hb

    assert set_worker_status("worker-hb-1", WorkerStatus.DRAINING) is True
    worker.refresh_from_db()
    assert worker.status == WorkerStatus.DRAINING

    assert set_worker_status("worker-hb-1", WorkerStatus.OFFLINE) is True
    worker.refresh_from_db()
    assert worker.status == WorkerStatus.OFFLINE
    assert worker.active_jobs == 0


@pytest.mark.django_db
def test_extend_job_lease_enforces_worker_id_attempt_and_state() -> None:
    """Lease extension succeeds only for owning worker, active attempt, and running state."""
    job = enqueue("work", {}, max_attempts=3)
    claimed = claim_jobs(["default"], worker_id="worker-1", limit=1, lease_s=30)[0]
    original_lease = claimed.lease_expires_at

    # Wrong worker rejected
    assert extend_job_lease(job.id, 1, "worker-wrong", lease_s=60) is False
    assert extend_worker_job_leases("worker-wrong", [(job.id, 1)], lease_s=60) == set()

    # Stale attempt rejected
    assert extend_job_lease(job.id, 99, "worker-1", lease_s=60) is False
    assert extend_worker_job_leases("worker-1", [(job.id, 99)], lease_s=60) == set()

    # Valid owner + attempt succeeds
    assert extend_job_lease(job.id, 1, "worker-1", lease_s=60) is True
    job.refresh_from_db()
    assert job.lease_expires_at is not None
    assert job.lease_expires_at > original_lease

    extended = extend_worker_job_leases("worker-1", [(job.id, 1)], lease_s=90)
    assert extended == {job.id}


@pytest.mark.django_db
def test_reap_expired_leases_recovers_recoverable_and_kills_exhausted_jobs() -> None:
    """Reaper requeues recoverable jobs, marks exhausted dead, and skips active leases."""
    recoverable = enqueue("work", {"k": "rec"}, max_attempts=3)
    exhausted = enqueue("work", {"k": "exh"}, max_attempts=1)
    active = enqueue("work", {"k": "act"}, max_attempts=3)

    claim_jobs(["default"], worker_id="crashed-worker", limit=3, lease_s=30)
    expired_at = datetime.now(tz=UTC) - timedelta(seconds=5)
    Job.objects.filter(id__in=[recoverable.id, exhausted.id]).update(lease_expires_at=expired_at)

    reap_result = reap_expired_leases(limit=100)
    assert set(reap_result.requeued_ids) == {recoverable.id}
    assert set(reap_result.dead_ids) == {exhausted.id}
    assert reap_result.total_reaped == 2

    recoverable.refresh_from_db()
    assert recoverable.state == JobState.QUEUED
    assert recoverable.worker_id is None
    assert recoverable.lease_expires_at is None
    assert recoverable.attempts == 1
    assert (
        Attempt.objects.get(job_id=recoverable.id, attempt_number=1).outcome == AttemptOutcome.LOST
    )

    exhausted.refresh_from_db()
    assert exhausted.state == JobState.DEAD
    assert exhausted.finished_at is not None
    assert exhausted.worker_id is None
    assert exhausted.lease_expires_at is None
    assert Attempt.objects.get(job_id=exhausted.id, attempt_number=1).outcome == AttemptOutcome.LOST

    active.refresh_from_db()
    assert active.state == JobState.RUNNING
    assert active.worker_id == "crashed-worker"


@pytest.mark.django_db
def test_heartbeat_after_lease_recovery_and_stale_zombie_worker_fencing() -> None:
    """Crashed worker after lease loss and re-claim cannot renew or overwrite attempt 2."""
    job = enqueue("work", {}, max_attempts=3)
    claim_jobs(["default"], worker_id="worker-1", limit=1, lease_s=30)

    # Simulate worker-1 freeze past lease expiration, then reaper recovery
    Job.objects.filter(id=job.id).update(
        lease_expires_at=datetime.now(tz=UTC) - timedelta(seconds=10),
    )
    reap_res = reap_expired_leases()
    assert reap_res.requeued_ids == [job.id]

    # Heartbeat from worker-1 after lease recovery must fail
    assert extend_job_lease(job.id, 1, "worker-1", lease_s=30) is False
    assert extend_worker_job_leases("worker-1", [(job.id, 1)], lease_s=30) == set()

    # Worker-2 claims attempt 2
    claimed2 = claim_jobs(["default"], worker_id="worker-2", limit=1, lease_s=30)
    assert len(claimed2) == 1
    assert claimed2[0].attempts == 2
    assert claimed2[0].worker_id == "worker-2"

    # Zombie worker-1 wakes up with attempt=1 and tries heartbeat, fail, and succeed
    assert extend_job_lease(job.id, 1, "worker-1", lease_s=30) is False
    assert ack_job_failed(job.id, 1, error="zombie error", permanent=True) == "fenced"
    assert ack_job_succeeded(job.id, 1, result={"zombie": True}) is False

    # Worker-2's state and result remain intact
    job.refresh_from_db()
    assert job.state == JobState.RUNNING
    assert job.attempts == 2
    assert job.worker_id == "worker-2"
    assert ack_job_succeeded(job.id, 2, result={"winner": "worker-2"}) is True

    job.refresh_from_db()
    assert job.state == JobState.SUCCEEDED
    assert job.result == {"winner": "worker-2"}
    assert Attempt.objects.get(job_id=job.id, attempt_number=1).outcome == AttemptOutcome.LOST
    assert Attempt.objects.get(job_id=job.id, attempt_number=2).outcome == AttemptOutcome.SUCCEEDED


@pytest.mark.django_db(transaction=True)
def test_concurrent_reapers_never_recover_same_attempt_twice() -> None:
    """Two concurrent LeaseReaperService / reap_expired_leases calls claim disjoint expired rows."""
    total_jobs = 12
    job_ids = {enqueue("work", {"i": i}, max_attempts=3).id for i in range(total_jobs)}
    claim_jobs(["default"], worker_id="dead-worker", limit=total_jobs, lease_s=30)
    Job.objects.filter(id__in=job_ids).update(
        lease_expires_at=datetime.now(tz=UTC) - timedelta(seconds=10),
    )

    barrier = threading.Barrier(2)

    def run_reaper(_: int) -> list[UUID]:
        try:
            barrier.wait(timeout=10)
            result = reap_expired_leases(limit=100)
            return result.requeued_ids + result.dead_ids
        finally:
            connections.close_all()

    with ThreadPoolExecutor(max_workers=2) as pool:
        per_reaper = list(pool.map(run_reaper, [1, 2]))

    all_reaped = [jid for batch in per_reaper for jid in batch]
    assert len(all_reaped) == total_jobs
    assert len(set(all_reaped)) == total_jobs
    assert set(all_reaped) == job_ids
    assert Attempt.objects.filter(outcome=AttemptOutcome.LOST).count() == total_jobs


@pytest.mark.django_db(transaction=True)
def test_shutdown_release_versus_successful_acknowledgement_race() -> None:
    """release_job_on_shutdown checks worker_id+attempt and never overwrites a succeeded job."""
    # Sequential terminal-state check + wrong worker check
    job1 = enqueue("work", {}, max_attempts=3)
    claim_jobs(["default"], worker_id="worker-a", limit=1)
    assert release_job_on_shutdown(job1.id, 1, "worker-wrong") == "fenced"
    assert ack_job_succeeded(job1.id, 1, result={"done": True}) is True
    assert release_job_on_shutdown(job1.id, 1, "worker-a") == "fenced"
    job1.refresh_from_db()
    assert job1.state == JobState.SUCCEEDED
    assert Attempt.objects.get(job_id=job1.id, attempt_number=1).outcome == AttemptOutcome.SUCCEEDED

    # Concurrent race between ack_job_succeeded and release_job_on_shutdown
    job2 = enqueue("work", {}, max_attempts=3)
    claim_jobs(["default"], worker_id="worker-b", limit=1)
    barrier = threading.Barrier(2)

    def do_ack() -> str:
        try:
            barrier.wait(timeout=10)
            return "succeeded" if ack_job_succeeded(job2.id, 1, result={"ok": 1}) else "fenced"
        finally:
            connections.close_all()

    def do_shutdown_release() -> str:
        try:
            barrier.wait(timeout=10)
            return release_job_on_shutdown(job2.id, 1, "worker-b")
        finally:
            connections.close_all()

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_ack = pool.submit(do_ack)
        f_rel = pool.submit(do_shutdown_release)
        r_ack = f_ack.result(timeout=10)
        r_rel = f_rel.result(timeout=10)

    assert {r_ack, r_rel} in ({"succeeded", "fenced"}, {"fenced", "queued"})
    job2.refresh_from_db()
    if r_ack == "succeeded":
        assert job2.state == JobState.SUCCEEDED
        assert (
            Attempt.objects.get(job_id=job2.id, attempt_number=1).outcome
            == AttemptOutcome.SUCCEEDED
        )
    else:
        assert job2.state == JobState.QUEUED
        assert Attempt.objects.get(job_id=job2.id, attempt_number=1).outcome == AttemptOutcome.LOST


@pytest.mark.django_db(transaction=True)
def test_heartbeat_database_failure_pauses_claiming_and_recovers() -> None:
    """Temporary DB failures in HeartbeatService pause job claiming until heartbeat recovers."""
    tracker = ActiveJobTracker()
    register_worker(
        "worker-db-flaky",
        hostname="host-a",
        pid=os.getpid(),
        queues=["default"],
        concurrency=2,
    )

    fail_mode = True

    def flaky_worker_hb(worker_id: str, *, active_jobs: int) -> bool:
        if fail_mode:
            raise DatabaseError("simulated transient connection drop")
        return update_worker_heartbeat(worker_id, active_jobs=active_jobs)

    hb = HeartbeatService(
        worker_id="worker-db-flaky",
        tracker=tracker,
        interval_s=0.05,
        lease_s=30,
    )

    with patch("forge.worker.heartbeat.update_worker_heartbeat", side_effect=flaky_worker_hb):
        hb.start()
        try:
            deadline = time.monotonic() + 3.0
            while hb.is_healthy and time.monotonic() < deadline:
                time.sleep(0.02)
            assert hb.is_healthy is False

            # Runner with unhealthy heartbeat refuses to claim
            enqueue("work", {"k": 1}, queue="default")
            runner = WorkerRunner(
                queues=["default"],
                concurrency=2,
                worker_id="worker-db-flaky",
                poll_interval_s=0.05,
                enable_heartbeat=False,
                enable_reaper=False,
            )
            # Attach the failing heartbeat service directly for this assertion
            runner._heartbeat_service = hb
            runner._executor = ThreadPoolExecutor(max_workers=2)
            try:
                assert runner.run_once() == 0
                assert Job.objects.filter(state=JobState.QUEUED).count() == 1

                # Recover DB -> heartbeat becomes healthy -> runner resumes claiming
                fail_mode = False
                deadline = time.monotonic() + 3.0
                while not hb.is_healthy and time.monotonic() < deadline:
                    time.sleep(0.02)
                assert hb.is_healthy is True

                assert runner.run_once() == 1
                assert Job.objects.filter(state=JobState.RUNNING).count() == 1
            finally:
                runner._shutdown_executor(wait=True)
        finally:
            hb.stop()


@pytest.mark.django_db(transaction=True)
def test_graceful_shutdown_drains_and_releases_unfinished_jobs() -> None:
    """Shutdown marks draining, waits up to timeout, releases unfinished, and goes offline."""
    started = threading.Event()
    unblock = threading.Event()

    @task("test.long_running_shutdown")
    def long_running(ctx: JobContext, payload: dict[str, Any]) -> dict[str, Any]:
        started.set()
        unblock.wait(timeout=5)
        return {"ok": True}

    job = enqueue("test.long_running_shutdown", {}, queue="default", max_attempts=3)
    runner = WorkerRunner(
        queues=["default"],
        concurrency=1,
        worker_id="worker-shutdown-test",
        poll_interval_s=0.05,
        heartbeat_interval_s=0.1,
        shutdown_timeout_s=0.25,
        enable_reaper=False,
    )

    t = threading.Thread(target=runner.run, daemon=True)
    t.start()
    assert started.wait(timeout=5)

    # Trigger shutdown while job is still blocked beyond the 0.25s shutdown timeout
    runner.stop(wait=True)
    t.join(timeout=5)
    unblock.set()

    worker = Worker.objects.get(worker_id="worker-shutdown-test")
    assert worker.status == WorkerStatus.OFFLINE
    assert worker.active_jobs == 0

    job.refresh_from_db()
    assert job.state == JobState.QUEUED
    assert job.worker_id is None
    assert job.lease_expires_at is None
    assert Attempt.objects.get(job_id=job.id, attempt_number=1).outcome == AttemptOutcome.LOST


@pytest.mark.django_db(transaction=True)
def test_shutdown_coordinator_allows_inflight_job_to_complete_within_timeout() -> None:
    """ShutdownCoordinator marks draining, waits for job completion within timeout, then offline."""
    register_worker(
        "worker-coord-ok",
        hostname="host-a",
        pid=os.getpid(),
        queues=["default"],
        concurrency=1,
    )
    job = enqueue("work", {}, max_attempts=3)
    claim_jobs(["default"], worker_id="worker-coord-ok", limit=1)

    tracker = ActiveJobTracker()
    stop_claiming = threading.Event()

    def run_in_thread() -> None:
        try:
            time.sleep(0.1)
            ack_job_succeeded(job.id, 1, result={"clean": True})
        finally:
            connections.close_all()

    with ThreadPoolExecutor(max_workers=1) as pool:
        fut = pool.submit(run_in_thread)
        tracker.add(job.id, 1, fut)
        fut.add_done_callback(lambda f: tracker.remove(job.id, f))

        coordinator = ShutdownCoordinator(
            worker_id="worker-coord-ok",
            tracker=tracker,
            stop_claiming_event=stop_claiming,
            timeout_s=5.0,
        )
        released = coordinator.shutdown()

    assert stop_claiming.is_set()
    assert released == []
    assert Worker.objects.get(worker_id="worker-coord-ok").status == WorkerStatus.OFFLINE
    job.refresh_from_db()
    assert job.state == JobState.SUCCEEDED


@pytest.mark.django_db
def test_active_job_tracker_removes_completed_released_and_lost_jobs() -> None:
    """ActiveJobTracker removes jobs when completed, released, or lost."""
    tracker = ActiveJobTracker()
    fut1: Future[Any] = Future()
    fut2: Future[Any] = Future()
    fut3: Future[Any] = Future()
    job1 = enqueue("t", {}).id
    job2 = enqueue("t", {}).id
    job3 = enqueue("t", {}).id

    tracker.add(job1, 1, fut1)
    tracker.add(job2, 1, fut2)
    tracker.add(job3, 1, fut3)
    assert len(tracker.active_leases()) == 3
    assert tracker.running_count == 3

    tracker.mark_lease_lost(job1, 1)
    assert {jid for jid, _ in tracker.active_leases()} == {job2, job3}

    tracker.mark_released(job2, 1)
    assert {jid for jid, _ in tracker.active_leases()} == {job3}

    tracker.remove(job3, fut3)
    assert tracker.active_leases() == []
    assert tracker.running_count == 2  # job1 & job2 futures still tracked until done


@pytest.mark.django_db
def test_lease_reaper_service_run_once() -> None:
    """LeaseReaperService executes reap_expired_leases cleanly."""
    job = enqueue("work", {}, max_attempts=2)
    claim_jobs(["default"], worker_id="w-dead", limit=1)
    Job.objects.filter(id=job.id).update(
        lease_expires_at=datetime.now(tz=UTC) - timedelta(seconds=5)
    )

    reaper = LeaseReaperService(interval_s=15.0)
    res = reaper.run_once()
    assert res.requeued_ids == [job.id]


@pytest.mark.django_db
def test_heartbeat_rejects_expired_lease_before_reaper_runs() -> None:
    """Heartbeat must reject renewal once lease_expires_at has passed, even pre-reaper."""
    job = enqueue("work", {}, max_attempts=3)
    claim_jobs(["default"], worker_id="worker-1", limit=1, lease_s=30)

    expired_at = datetime.now(tz=UTC) - timedelta(seconds=5)
    Job.objects.filter(id=job.id).update(lease_expires_at=expired_at)

    assert extend_job_lease(job.id, 1, "worker-1", lease_s=30) is False
    assert extend_worker_job_leases("worker-1", [(job.id, 1)], lease_s=30) == set()

    job.refresh_from_db()
    assert job.state == JobState.RUNNING
    assert job.lease_expires_at == expired_at


@pytest.mark.django_db(transaction=True)
def test_old_future_completion_does_not_clear_newer_attempt_lease() -> None:
    """Completion of an older future after reclaim by the same worker keeps attempt 2 tracked."""
    job = enqueue("work", {}, max_attempts=3)
    claimed1 = claim_jobs(["default"], worker_id="same-worker", limit=1, lease_s=30)[0]

    tracker = ActiveJobTracker()
    hb = HeartbeatService(worker_id="same-worker", tracker=tracker, interval_s=10.0, lease_s=30)
    register_worker(
        "same-worker",
        hostname="host-a",
        pid=os.getpid(),
        queues=["default"],
        concurrency=2,
    )

    attempt1_release = threading.Event()
    attempt1_done = threading.Event()
    attempt2_release = threading.Event()

    def old_task() -> str:
        attempt1_release.wait(timeout=5)
        return "stale-done"

    def new_task() -> str:
        attempt2_release.wait(timeout=5)
        return "new-done"

    with ThreadPoolExecutor(max_workers=2) as pool:
        fut1 = pool.submit(old_task)
        tracker.add(claimed1.id, claimed1.attempts, fut1)

        def on_fut1_done(done_fut: Future[Any]) -> None:
            tracker.remove(claimed1.id, done_fut, expected_attempt=claimed1.attempts)
            attempt1_done.set()

        fut1.add_done_callback(on_fut1_done)

        # Simulate lease loss + reaper recovery while fut1 is still blocked
        Job.objects.filter(id=job.id).update(
            lease_expires_at=datetime.now(tz=UTC) - timedelta(seconds=5)
        )
        assert reap_expired_leases().requeued_ids == [job.id]

        # Same worker reclaims attempt 2
        claimed2 = claim_jobs(["default"], worker_id="same-worker", limit=1, lease_s=30)[0]
        assert claimed2.attempts == 2
        fut2 = pool.submit(new_task)
        tracker.add(claimed2.id, claimed2.attempts, fut2)
        fut2.add_done_callback(
            lambda done_fut: tracker.remove(
                claimed2.id, done_fut, expected_attempt=claimed2.attempts
            )
        )

        # Now old fut1 completes -> must NOT remove attempt 2's lease tracking!
        attempt1_release.set()
        assert attempt1_done.wait(timeout=5)

        assert tracker.active_leases() == [(job.id, 2)]
        assert hb.beat_once() == {job.id}

        # Clean up fut2
        attempt2_release.set()
        fut2.result(timeout=5)
        deadline = time.monotonic() + 2.0
        while tracker.active_leases() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert tracker.active_leases() == []
