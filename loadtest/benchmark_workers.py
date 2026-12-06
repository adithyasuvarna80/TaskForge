"""Real multi-worker benchmark script measuring TaskForge throughput, pickup latency, and recovery."""

from __future__ import annotations

import argparse
import os
import platform
import signal
import subprocess
import sys
import time
from pathlib import Path

import django

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings.dev")
django.setup()

from django.db import connection, transaction  # noqa: E402

from forge.enqueue import enqueue  # noqa: E402
from forge.models import Job, JobState, Queue  # noqa: E402


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, int(round((pct / 100.0) * (len(ordered) - 1))))
    return ordered[idx]


def _read_mem_gb() -> float:
    meminfo = Path("/proc/meminfo")
    if not meminfo.exists():
        return 0.0
    for line in meminfo.read_text().splitlines():
        if line.startswith("MemTotal:"):
            kb = int(line.split()[1])
            return round(kb / (1024.0 * 1024.0), 2)
    return 0.0


def run_benchmark(worker_count: int, concurrency: int, num_jobs: int) -> None:
    queue_name = f"bench-w{worker_count}"
    Job.objects.filter(queue_id=queue_name).delete()
    Queue.objects.filter(name=queue_name).delete()
    q_obj, _ = Queue.objects.get_or_create(name=queue_name)

    # 1. Measure single-job enqueue latency/RPS (100 sequential enqueues)
    t0 = time.perf_counter()
    for i in range(100):
        enqueue("send_email", {"to": f"single{i}@bench.local"}, queue=queue_name)
    single_s = time.perf_counter() - t0
    single_rps = 100.0 / max(single_s, 0.001)

    # 2. Measure transactional bulk enqueue throughput
    t1 = time.perf_counter()
    remaining_for_bulk = max(0, num_jobs - 100)
    with transaction.atomic():
        for i in range(remaining_for_bulk):
            enqueue("send_email", {"to": f"bulk{i}@bench.local"}, queue=queue_name)
    bulk_s = time.perf_counter() - t1
    bulk_jps = remaining_for_bulk / max(bulk_s, 0.001)

    # 3. Spawn real worker processes and measure processing throughput + pickup latency
    procs = [
        subprocess.Popen(  # noqa: S603
            [
                sys.executable,
                "/app/manage.py",
                "forge_worker",
                "--queues",
                queue_name,
                "--worker-id",
                f"bench-{worker_count}-{idx}",
                "--concurrency",
                str(concurrency),
                "--poll-interval",
                "0.05",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        for idx in range(worker_count)
    ]

    proc_start = time.perf_counter()
    try:
        deadline = time.monotonic() + 180.0
        while time.monotonic() < deadline:
            done = Job.objects.filter(queue=q_obj, state=JobState.SUCCEEDED).count()
            if done >= num_jobs:
                break
            time.sleep(0.1)
        proc_elapsed = time.perf_counter() - proc_start
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            p.wait(timeout=10.0)

    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT EXTRACT(EPOCH FROM (started_at - run_at)) * 1000.0
            FROM forge_job
            WHERE queue = %s AND state = 'succeeded' AND started_at IS NOT NULL;
            """,
            (queue_name,),
        )
        latencies = [max(0.0, float(r[0])) for r in cursor.fetchall()]

    p50 = _percentile(latencies, 50.0)
    p99 = _percentile(latencies, 99.0)
    proc_throughput = len(latencies) / max(proc_elapsed, 0.001)

    sys.stdout.write(
        f"WORKERS={worker_count} CONCURRENCY={concurrency} JOBS={len(latencies)} "
        f"SINGLE_ENQUEUE_JPS={single_rps:.1f} BULK_ENQUEUE_JPS={bulk_jps:.1f} "
        f"PROCESS_DURATION_S={proc_elapsed:.2f} PROCESS_JPS={proc_throughput:.1f} "
        f"PICKUP_P50_MS={p50:.1f} PICKUP_P99_MS={p99:.1f}\n"
    )
    sys.stdout.flush()

    Job.objects.filter(queue=q_obj).delete()
    Queue.objects.filter(name=queue_name).delete()


def measure_failure_recovery() -> None:
    Job.objects.filter(queue_id="bench-failover").delete()
    Queue.objects.filter(name="bench-failover").delete()
    q_obj, _ = Queue.objects.get_or_create(name="bench-failover")
    job = enqueue("slow", {"duration_s": 2.0}, queue="bench-failover", max_attempts=3)

    w1 = subprocess.Popen(  # noqa: S603
        [
            sys.executable,
            "/app/manage.py",
            "forge_worker",
            "--queues",
            "bench-failover",
            "--worker-id",
            "bench-fail-1",
            "--lease-s",
            "3",
            "--heartbeat-interval",
            "1.0",
            "--reaper-interval",
            "60.0",
            "--poll-interval",
            "0.05",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    w2: subprocess.Popen[bytes] | None = None
    try:
        while True:
            job.refresh_from_db()
            if job.state == JobState.RUNNING:
                break
            time.sleep(0.05)

        kill_at = time.perf_counter()
        os.kill(w1.pid, signal.SIGKILL)
        w1.wait(timeout=5.0)

        w2 = subprocess.Popen(  # noqa: S603
            [
                sys.executable,
                "/app/manage.py",
                "forge_worker",
                "--queues",
                "bench-failover",
                "--worker-id",
                "bench-fail-2",
                "--lease-s",
                "10",
                "--reaper-interval",
                "0.5",
                "--poll-interval",
                "0.05",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        while True:
            job.refresh_from_db()
            if job.state == JobState.SUCCEEDED:
                break
            time.sleep(0.05)
        recovery_s = time.perf_counter() - kill_at
        sys.stdout.write(f"FAILURE_RECOVERY_S={recovery_s:.2f}\n")
    finally:
        if w1.poll() is None:
            w1.kill()
        if w2 is not None:
            w2.terminate()
            w2.wait(timeout=10.0)
        Job.objects.filter(queue=q_obj).delete()
        Queue.objects.filter(name="bench-failover").delete()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--jobs", type=int, default=500)
    parser.add_argument("--concurrency", type=int, default=4)
    args = parser.parse_args()

    sys.stdout.write(
        f"SYSTEM={platform.system()} MACHINE={platform.machine()} "
        f"CPU_COUNT={os.cpu_count()} RAM_GB={_read_mem_gb()} PYTHON={platform.python_version()}\n"
    )
    sys.stdout.flush()
    for w in (1, 2, 4):
        run_benchmark(w, args.concurrency, args.jobs)
    measure_failure_recovery()


if __name__ == "__main__":
    main()
