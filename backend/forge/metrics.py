"""Prometheus metrics instrumentation for TaskForge core engine."""

from __future__ import annotations

import threading

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    REGISTRY,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)

JOBS_ENQUEUED_TOTAL = Counter(
    "forge_jobs_enqueued_total",
    "Total number of jobs enqueued in TaskForge",
    ["queue", "task"],
)

JOBS_FINISHED_TOTAL = Counter(
    "forge_jobs_finished_total",
    "Total number of job attempts finished by outcome",
    ["queue", "task", "outcome"],
)

JOB_DURATION_SECONDS = Histogram(
    "forge_job_duration_seconds",
    "Execution duration of finished job attempts in seconds",
    ["queue", "task"],
)

JOB_WAIT_SECONDS = Histogram(
    "forge_job_wait_seconds",
    "Queue wait latency from scheduled run_at until claim in seconds",
    ["queue", "task"],
)

QUEUE_DEPTH = Gauge(
    "forge_queue_depth",
    "Number of currently queued jobs per queue",
    ["queue"],
)

WORKERS_ALIVE = Gauge(
    "forge_workers_alive",
    "Number of active or draining workers with a recent heartbeat",
)

LEASE_EXPIRATIONS_TOTAL = Counter(
    "forge_lease_expirations_total",
    "Total expired job leases recovered by the reaper",
)

_GAUGE_LOCK = threading.Lock()
_TRACKED_QUEUES: set[str] = set()


def record_job_enqueued(queue: str, task: str) -> None:
    """Increment the enqueued jobs counter."""
    JOBS_ENQUEUED_TOTAL.labels(queue=queue, task=task).inc()


def record_job_claimed_wait(queue: str, task: str, wait_s: float) -> None:
    """Observe non-negative wait duration when a job is claimed."""
    JOB_WAIT_SECONDS.labels(queue=queue, task=task).observe(max(0.0, float(wait_s)))


def record_job_finished(
    queue: str,
    task: str,
    outcome: str,
    duration_s: float | None = None,
) -> None:
    """Record terminal/attempt finish count and optional execution duration."""
    JOBS_FINISHED_TOTAL.labels(queue=queue, task=task, outcome=outcome).inc()
    if duration_s is not None:
        JOB_DURATION_SECONDS.labels(queue=queue, task=task).observe(max(0.0, float(duration_s)))


def record_lease_expirations(count: int) -> None:
    """Increment expired-lease counter by the number of reaped attempts."""
    if count > 0:
        LEASE_EXPIRATIONS_TOTAL.inc(count)


def update_gauges(queue_depths: dict[str, int], workers_alive: int) -> None:
    """Update queue depth and alive worker gauges cleanly."""
    with _GAUGE_LOCK:
        for known_queue in list(_TRACKED_QUEUES):
            if known_queue not in queue_depths:
                QUEUE_DEPTH.labels(queue=known_queue).set(0)
        for queue_name, depth in queue_depths.items():
            _TRACKED_QUEUES.add(queue_name)
            QUEUE_DEPTH.labels(queue=queue_name).set(max(0, int(depth)))
        WORKERS_ALIVE.set(max(0, int(workers_alive)))


def render_metrics_text() -> tuple[bytes, str]:
    """Render Prometheus exposition bytes and HTTP Content-Type header value."""
    return generate_latest(REGISTRY), CONTENT_TYPE_LATEST
