"""Phase 7 automated reliability & concurrency integration tests against PostgreSQL 16."""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import pytest
from django.db import connections

from forge.enqueue import enqueue_with_status
from forge.ids import uuid7
from forge.models import Attempt, AttemptOutcome, Job, JobState, Queue
from forge.registry import JobContext, clear_registry, get_task, task
from forge.worker.runner import WorkerRunner


@pytest.mark.django_db(transaction=True)
def test_twenty_concurrent_identical_idempotency_submissions() -> None:
    """20 simultaneous threads with identical idempotency_key create strictly 1 job."""
    clear_registry()
    try:

        @task("phase7.idem_task", queue="default")
        def idem_task(ctx: JobContext, payload: dict[str, Any]) -> dict[str, Any]:
            return {"ok": True}

        barrier = threading.Barrier(20)
        results: list[tuple[UUID, bool]] = []
        errors: list[BaseException] = []
        lock = threading.Lock()

        def _submit(worker_idx: int) -> None:
            connections.close_all()
            try:
                barrier.wait(timeout=10.0)
                job, created = enqueue_with_status(
                    "phase7.idem_task",
                    {"sender": worker_idx},
                    queue="default",
                    idempotency_key="phase7-concurrent-20-key",
                )
                with lock:
                    results.append((job.id, created))
            except BaseException as exc:
                with lock:
                    errors.append(exc)
            finally:
                connections.close_all()

        threads = [threading.Thread(target=_submit, args=(i,)) for i in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=20.0)

        assert errors == []
        assert len(results) == 20
        unique_ids = {job_id for job_id, _ in results}
        assert len(unique_ids) == 1
        assert sum(1 for _, created in results if created) == 1
        assert Job.objects.filter(idempotency_key="phase7-concurrent-20-key").count() == 1
    finally:
        clear_registry()


@pytest.mark.django_db(transaction=True)
def test_sixteen_worker_threads_process_10000_jobs_without_duplicates() -> None:
    """16 concurrent worker threads process 10,000 jobs cleanly without duplicates or loss."""
    clear_registry()
    try:
        exec_lock = threading.Lock()
        executed_ids: list[UUID] = []

        @task("phase7.fast_10k", queue="bench10k")
        def fast_10k(ctx: JobContext, payload: dict[str, Any]) -> dict[str, Any]:
            with exec_lock:
                executed_ids.append(ctx.job_id)
            return {"i": payload.get("i")}

        assert get_task("phase7.fast_10k") is not None
        queue_obj, _ = Queue.objects.get_or_create(name="bench10k")

        now = datetime.now(tz=UTC)
        total_jobs = 10_000
        job_objs = [
            Job(
                id=uuid7(),
                queue=queue_obj,
                task="phase7.fast_10k",
                payload={"i": idx},
                state=JobState.QUEUED,
                priority=0,
                run_at=now,
                max_attempts=3,
                timeout_s=60,
            )
            for idx in range(total_jobs)
        ]
        Job.objects.bulk_create(job_objs, batch_size=2000)

        runner = WorkerRunner(
            queues=("bench10k",),
            concurrency=16,
            worker_id="worker-16t-10k",
            poll_interval_s=0.05,
            enable_heartbeat=False,
            enable_reaper=False,
            shutdown_timeout_s=15.0,
        )

        with ThreadPoolExecutor(max_workers=1) as pool:
            worker_future = pool.submit(runner.run)
            deadline = time.monotonic() + 180.0
            while time.monotonic() < deadline:
                succeeded = Job.objects.filter(
                    queue_id="bench10k",
                    state=JobState.SUCCEEDED,
                ).count()
                if succeeded == total_jobs:
                    break
                time.sleep(0.2)
            runner.stop(wait=True)
            worker_future.result(timeout=20.0)

        assert (
            Job.objects.filter(queue_id="bench10k", state=JobState.SUCCEEDED).count() == total_jobs
        )
        assert (
            Job.objects.filter(queue_id="bench10k").exclude(state=JobState.SUCCEEDED).count() == 0
        )
        assert len(executed_ids) == total_jobs
        assert len(set(executed_ids)) == total_jobs
        assert (
            Attempt.objects.filter(
                job__queue_id="bench10k",
                outcome=AttemptOutcome.SUCCEEDED,
            ).count()
            == total_jobs
        )
    finally:
        clear_registry()
