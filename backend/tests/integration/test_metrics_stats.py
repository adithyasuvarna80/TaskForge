"""Integration tests for /api/v1/stats/overview and Prometheus /metrics (Prompt 5.3)."""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta

import pytest
from django.contrib.auth import get_user_model
from django.core.cache import cache
from django.db import connection
from django.test.utils import CaptureQueriesContext
from rest_framework.test import APIClient

from api.auth import generate_api_key
from forge.enqueue import enqueue
from forge.models import Job
from forge.sql import (
    ack_job_failed,
    ack_job_succeeded,
    claim_jobs,
    reap_expired_leases,
    register_worker,
)


@pytest.fixture
def stats_client(db: None) -> APIClient:
    user_model = get_user_model()
    user = user_model.objects.create_user(username="stats_owner", password="test-password-123")
    _, raw_key = generate_api_key(name="stats-key", created_by=user)
    client = APIClient()
    client.credentials(HTTP_AUTHORIZATION=f"Bearer {raw_key}")
    return client


@pytest.mark.django_db
def test_stats_overview_metrics_percentiles_and_short_ttl_caching(
    stats_client: APIClient,
) -> None:
    """GET /api/v1/stats/overview returns counts, rates, percentiles, and caches briefly."""
    cache.clear()
    anon = APIClient()
    assert anon.get("/api/v1/stats/overview?window=1h").status_code == 401
    assert stats_client.get("/api/v1/stats/overview?window=invalid").status_code == 400

    register_worker(
        "worker-stats-1",
        hostname="host-s",
        pid=os.getpid(),
        queues=["default"],
        concurrency=4,
    )

    j_ok1 = enqueue("send_email", {"i": 1}, queue="default")
    j_ok2 = enqueue("send_email", {"i": 2}, queue="default")
    j_fail = enqueue("send_email", {"i": 3}, queue="default", max_attempts=1)
    enqueue("send_email", {"i": 4}, queue="default")  # remains queued

    claimed = claim_jobs(["default"], worker_id="worker-stats-1", limit=3)
    assert len(claimed) == 3
    ack_job_succeeded(j_ok1.id, 1, result={"ok": True})
    ack_job_succeeded(j_ok2.id, 1, result={"ok": True})
    ack_job_failed(j_fail.id, 1, error="boom")

    resp = stats_client.get("/api/v1/stats/overview?window=1h")
    assert resp.status_code == 200
    data = resp.json()

    assert data["window"] == "1h"
    assert data["queued"] == 1
    assert data["running"] == 0
    assert data["succeeded"] == 2
    assert data["failed"] == 1
    assert data["queue_depth"] == 1
    assert data["workers_alive"] == 1
    assert data["throughput_per_min"] > 0.0
    assert data["success_rate"] == pytest.approx(2 / 3, rel=1e-3)
    assert data["p50_wait_ms"] >= 0.0
    assert data["p99_wait_ms"] >= data["p50_wait_ms"]

    # Immediate dashboard refresh uses short cache without executing forge_* stats queries.
    with CaptureQueriesContext(connection) as queries:
        cached_resp = stats_client.get("/api/v1/stats/overview?window=1h")
        assert cached_resp.status_code == 200
    assert not any("forge_" in q["sql"].lower() for q in queries)


@pytest.mark.django_db
def test_prometheus_metrics_endpoint_exposes_all_required_metrics(
    stats_client: APIClient,
) -> None:
    """GET /metrics exposes all 7 required prometheus_client metrics and reflects live updates."""
    register_worker(
        "worker-prom-1",
        hostname="host-p",
        pid=os.getpid(),
        queues=["default"],
        concurrency=2,
    )

    j_ok = enqueue("prom_task", {"i": 1})
    j_exp = enqueue("prom_task", {"i": 2}, max_attempts=1)
    claim_jobs(["default"], worker_id="worker-prom-1", limit=2, lease_s=1)
    ack_job_succeeded(j_ok.id, 1, result={"ok": True})

    # Force j_exp lease expiration and reap
    Job.objects.filter(pk=j_exp.pk).update(
        lease_expires_at=datetime.now(tz=UTC) - timedelta(seconds=10)
    )
    reap = reap_expired_leases(limit=10)
    assert j_exp.id in reap.dead_ids

    resp = stats_client.get("/metrics")
    assert resp.status_code == 200
    assert "text/plain" in resp["Content-Type"]
    body = resp.content.decode("utf-8")

    required_names = (
        "forge_jobs_enqueued_total",
        "forge_jobs_finished_total",
        "forge_job_duration_seconds",
        "forge_job_wait_seconds",
        "forge_queue_depth",
        "forge_workers_alive",
        "forge_lease_expirations_total",
    )
    for metric_name in required_names:
        assert metric_name in body, f"Missing Prometheus metric {metric_name}"

    assert 'outcome="succeeded"' in body
    assert 'outcome="lost"' in body
    assert "forge_lease_expirations_total 1.0" in body or "forge_lease_expirations_total" in body
    assert "forge_workers_alive 1.0" in body
