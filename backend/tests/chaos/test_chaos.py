"""Docker-driven chaos test suite for TaskForge fault tolerance (Prompt 7.2).

Run explicitly via ``make chaos`` (excluded from fast default pytest runs).
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import quote

import pytest
from django.db import connection, connections

from forge.enqueue import enqueue, enqueue_with_status
from forge.models import Attempt, AttemptOutcome, Job, JobState, Queue, Schedule


def _subprocess_env() -> dict[str, str]:
    """Pass active test PostgreSQL connection settings down to worker/scheduler subprocesses."""
    settings_dict = connection.settings_dict
    db_name = str(settings_dict["NAME"])
    db_user = str(settings_dict["USER"])
    db_pass = quote(str(settings_dict.get("PASSWORD") or ""), safe="")
    db_host = str(settings_dict.get("HOST") or "db")
    db_port = str(settings_dict.get("PORT") or "5432")
    env = dict(os.environ)
    env["POSTGRES_DB"] = db_name
    env["POSTGRES_USER"] = db_user
    env["POSTGRES_PASSWORD"] = str(settings_dict.get("PASSWORD") or "")
    env["POSTGRES_HOST"] = db_host
    env["POSTGRES_PORT"] = db_port
    env["DATABASE_URL"] = f"postgresql://{db_user}:{db_pass}@{db_host}:{db_port}/{db_name}"
    env["PYTHONUNBUFFERED"] = "1"
    return env


def _spawn_worker(
    *,
    queues: str,
    worker_id: str,
    concurrency: int = 2,
    poll_interval: float = 0.1,
    lease_s: int = 5,
    heartbeat_interval: float = 1.0,
    reaper_interval: float = 1.0,
    shutdown_timeout: float = 10.0,
) -> subprocess.Popen[str]:
    return subprocess.Popen(  # noqa: S603
        [
            sys.executable,
            "manage.py",
            "forge_worker",
            "--queues",
            queues,
            "--worker-id",
            worker_id,
            "--concurrency",
            str(concurrency),
            "--poll-interval",
            str(poll_interval),
            "--lease-s",
            str(lease_s),
            "--heartbeat-interval",
            str(heartbeat_interval),
            "--reaper-interval",
            str(reaper_interval),
            "--shutdown-timeout",
            str(shutdown_timeout),
        ],
        env=_subprocess_env(),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def _spawn_scheduler(*, lock_id: int = 720001) -> subprocess.Popen[str]:
    return subprocess.Popen(  # noqa: S603
        [
            sys.executable,
            "manage.py",
            "forge_scheduler",
            "--poll-interval",
            "0.2",
            "--lock-id",
            str(lock_id),
        ],
        env=_subprocess_env(),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def _terminate_process(proc: subprocess.Popen[Any]) -> None:
    if proc.poll() is not None:
        return
    try:
        proc.terminate()
        proc.wait(timeout=10.0)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5.0)


@pytest.mark.chaos
@pytest.mark.django_db(transaction=True)
def test_chaos_1_kill_worker_mid_job_recovers_expired_lease() -> None:
    """Scenario 1: SIGKILL worker mid-job -> lease expires -> recovery worker completes job."""
    Queue.objects.get_or_create(name="chaos-kill")
    job = enqueue("slow", {"duration_s": 2.0}, queue="chaos-kill", max_attempts=3)

    worker_a = _spawn_worker(
        queues="chaos-kill",
        worker_id="chaos-kill-a",
        lease_s=3,
        heartbeat_interval=1.0,
        reaper_interval=60.0,
    )
    worker_b: subprocess.Popen[str] | None = None
    try:
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            job.refresh_from_db()
            if job.state == JobState.RUNNING and job.worker_id == "chaos-kill-a":
                break
            time.sleep(0.1)
        assert job.state == JobState.RUNNING

        # Hard kill Worker A while holding the lease
        os.kill(worker_a.pid, signal.SIGKILL)
        worker_a.wait(timeout=5.0)

        # Wait past lease expiration and launch Worker B to reap & finish
        time.sleep(3.5)
        worker_b = _spawn_worker(
            queues="chaos-kill",
            worker_id="chaos-kill-b",
            lease_s=10,
            heartbeat_interval=1.0,
            reaper_interval=0.5,
        )

        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            job.refresh_from_db()
            if job.state == JobState.SUCCEEDED:
                break
            time.sleep(0.2)

        assert job.state == JobState.SUCCEEDED
        assert job.attempts == 2
        attempts = list(Attempt.objects.filter(job=job).order_by("attempt_number"))
        assert len(attempts) == 2
        assert attempts[0].outcome == AttemptOutcome.LOST
        assert attempts[1].outcome == AttemptOutcome.SUCCEEDED
    finally:
        _terminate_process(worker_a)
        if worker_b is not None:
            _terminate_process(worker_b)


@pytest.mark.chaos
@pytest.mark.django_db(transaction=True)
def test_chaos_2_pause_worker_60s_and_resume_fences_stale_worker() -> None:
    """Scenario 2: Freeze worker with SIGSTOP for 60s -> lease reaped -> stale ack fenced."""
    if not hasattr(signal, "SIGSTOP") or not hasattr(signal, "SIGCONT"):
        pytest.skip("SIGSTOP/SIGCONT require POSIX OS")

    Queue.objects.get_or_create(name="chaos-pause")
    job = enqueue("slow", {"duration_s": 2.0}, queue="chaos-pause", max_attempts=3)

    worker_a = _spawn_worker(
        queues="chaos-pause",
        worker_id="chaos-pause-a",
        lease_s=5,
        heartbeat_interval=2.0,
        reaper_interval=60.0,
    )
    worker_b: subprocess.Popen[str] | None = None
    try:
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            job.refresh_from_db()
            if job.state == JobState.RUNNING and job.worker_id == "chaos-pause-a":
                break
            time.sleep(0.1)
        assert job.state == JobState.RUNNING

        # Pause Worker A for 60 seconds using SIGSTOP
        os.kill(worker_a.pid, signal.SIGSTOP)
        time.sleep(60.0)

        worker_b = _spawn_worker(
            queues="chaos-pause",
            worker_id="chaos-pause-b",
            lease_s=10,
            heartbeat_interval=1.0,
            reaper_interval=0.5,
        )
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            job.refresh_from_db()
            if job.state == JobState.SUCCEEDED:
                break
            time.sleep(0.2)
        assert job.state == JobState.SUCCEEDED
        assert job.attempts == 2

        # Resume Worker A and allow its stale thread to finish & attempt ack (must be fenced)
        os.kill(worker_a.pid, signal.SIGCONT)
        time.sleep(3.0)

        job.refresh_from_db()
        assert job.state == JobState.SUCCEEDED
        assert job.attempts == 2
        attempts = list(Attempt.objects.filter(job=job).order_by("attempt_number"))
        assert len(attempts) == 2
        assert attempts[0].outcome == AttemptOutcome.LOST
        assert attempts[1].outcome == AttemptOutcome.SUCCEEDED
    finally:
        if hasattr(signal, "SIGCONT") and worker_a.poll() is None:
            try:
                os.kill(worker_a.pid, signal.SIGCONT)
            except OSError:
                pass
        _terminate_process(worker_a)
        if worker_b is not None:
            _terminate_process(worker_b)


@pytest.mark.chaos
@pytest.mark.django_db(transaction=True)
def test_chaos_4_sigterm_during_deploy_graceful_drain() -> None:
    """Scenario 4: SIGTERM during active execution drains cleanly with zero lost jobs."""
    Queue.objects.get_or_create(name="chaos-sigterm")
    jobs = [enqueue("slow", {"duration_s": 0.4}, queue="chaos-sigterm") for _ in range(10)]

    worker_a = _spawn_worker(
        queues="chaos-sigterm",
        worker_id="chaos-sigterm-a",
        concurrency=2,
        lease_s=15,
        shutdown_timeout=10.0,
    )
    worker_b: subprocess.Popen[str] | None = None
    try:
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            running_or_done = Job.objects.filter(
                queue_id="chaos-sigterm",
                state__in=[JobState.RUNNING, JobState.SUCCEEDED],
            ).count()
            if running_or_done >= 2:
                break
            time.sleep(0.1)

        worker_a.terminate()
        exit_code = worker_a.wait(timeout=15.0)
        assert exit_code == 0

        # No jobs left stranded in running state after clean drain
        assert Job.objects.filter(queue_id="chaos-sigterm", state=JobState.RUNNING).count() == 0

        worker_b = _spawn_worker(
            queues="chaos-sigterm",
            worker_id="chaos-sigterm-b",
            concurrency=4,
            poll_interval=0.1,
        )
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            if Job.objects.filter(queue_id="chaos-sigterm", state=JobState.SUCCEEDED).count() == 10:
                break
            time.sleep(0.2)

        for job in jobs:
            job.refresh_from_db()
            assert job.state == JobState.SUCCEEDED
    finally:
        _terminate_process(worker_a)
        if worker_b is not None:
            _terminate_process(worker_b)


@pytest.mark.chaos
@pytest.mark.django_db(transaction=True)
def test_chaos_5_three_simultaneous_schedulers_fire_once() -> None:
    """Scenario 5: Start 3 scheduler processes simultaneously -> strictly 1 scheduled job."""
    queue_obj, _ = Queue.objects.get_or_create(name="chaos-sched")
    past = datetime.now(tz=UTC) - timedelta(seconds=10)
    Schedule.objects.create(
        name="chaos-three-leaders",
        cron_expression="0 0 1 1 *",
        task="send_email",
        queue=queue_obj,
        payload={"to": "sched-chaos@example.com"},
        enabled=True,
        next_run_at=past,
    )

    procs = [_spawn_scheduler(lock_id=720099) for _ in range(3)]
    try:
        deadline = time.monotonic() + 12.0
        while time.monotonic() < deadline:
            if Job.objects.filter(queue_id="chaos-sched").count() >= 1:
                break
            time.sleep(0.1)
        time.sleep(1.5)
        assert Job.objects.filter(queue_id="chaos-sched").count() == 1
    finally:
        for p in procs:
            _terminate_process(p)


@pytest.mark.chaos
@pytest.mark.django_db(transaction=True)
def test_chaos_6_fifty_concurrent_identical_submissions_create_one_job() -> None:
    """Scenario 6: 50 concurrent identical idempotency submissions create strictly 1 job."""
    Queue.objects.get_or_create(name="chaos-idem")
    barrier = threading.Barrier(50)
    ids: list[str] = []
    errors: list[BaseException] = []
    lock = threading.Lock()

    def _submit() -> None:
        connections.close_all()
        try:
            barrier.wait(timeout=10.0)
            job, _ = enqueue_with_status(
                "send_email",
                {"to": "chaos50@example.com"},
                queue="chaos-idem",
                idempotency_key="chaos-50-same-key",
            )
            with lock:
                ids.append(str(job.id))
        except BaseException as exc:
            with lock:
                errors.append(exc)
        finally:
            connections.close_all()

    threads = [threading.Thread(target=_submit) for _ in range(50)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=20.0)

    assert errors == []
    assert len(ids) == 50
    assert len(set(ids)) == 1
    assert (
        Job.objects.filter(queue_id="chaos-idem", idempotency_key="chaos-50-same-key").count() == 1
    )


@pytest.mark.chaos
@pytest.mark.django_db(transaction=True)
def test_chaos_7_poison_job_exhausts_retries_into_dlq() -> None:
    """Scenario 7: Poison job always fails and transitions to DEAD (DLQ) after max_attempts."""
    Queue.objects.get_or_create(name="chaos-poison")
    job = enqueue(
        "flaky",
        {"fail_until_attempt": 99},
        queue="chaos-poison",
        max_attempts=3,
    )

    worker = _spawn_worker(queues="chaos-poison", worker_id="chaos-poison-w", poll_interval=0.1)
    try:
        deadline = time.monotonic() + 25.0
        while time.monotonic() < deadline:
            # Make retries due immediately in chaos test to avoid waiting random backoff
            Job.objects.filter(pk=job.id, state=JobState.QUEUED).update(
                run_at=datetime.now(tz=UTC) - timedelta(seconds=1),
            )
            job.refresh_from_db()
            if job.state == JobState.DEAD:
                break
            time.sleep(0.25)

        job.refresh_from_db()
        assert job.state == JobState.DEAD
        assert job.attempts == 3
        assert Attempt.objects.filter(job=job, outcome=AttemptOutcome.FAILED).count() == 3
    finally:
        _terminate_process(worker)
