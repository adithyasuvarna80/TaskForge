"""Integration tests for REST API v1 jobs and queues endpoints (Prompt 2.3)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from django.contrib.auth import get_user_model
from django.db import connection
from django.test.utils import CaptureQueriesContext
from rest_framework.test import APIClient

from api.auth import generate_api_key
from forge.enqueue import enqueue, enqueue_with_status
from forge.models import Job, JobState, Queue


@pytest.fixture
def auth_client(db: None) -> APIClient:
    """Authenticated API client using an active tf_live_ API key."""
    User = get_user_model()
    user = User.objects.create_user(username="producer", password="test-password-123")
    _, raw_key = generate_api_key(name="test-producer", created_by=user)
    client = APIClient()
    client.credentials(HTTP_AUTHORIZATION=f"Bearer {raw_key}")
    return client


@pytest.mark.django_db
def test_jobs_endpoints_require_authentication() -> None:
    """All v1 job and queue endpoints must reject unauthenticated callers with 401."""
    client = APIClient()
    for method, url in (
        ("get", "/api/v1/jobs"),
        ("post", "/api/v1/jobs"),
        ("post", "/api/v1/jobs/bulk"),
        ("get", "/api/v1/queues"),
    ):
        response = getattr(client, method)(url, format="json")
        assert response.status_code == 401
        body = response.json()
        assert "error" in body
        assert "code" in body["error"]


@pytest.mark.django_db
def test_post_job_create_and_idempotent_duplicate(auth_client: APIClient) -> None:
    """POST /api/v1/jobs creates a job and returns existing job on duplicate key."""
    payload = {
        "task": "send_email",
        "payload": {"to": "buyer@example.com"},
        "queue": "emails",
        "priority": 5,
        "idempotency_key": "order-1042",
    }

    first = auth_client.post("/api/v1/jobs", payload, format="json")
    assert first.status_code == 201
    first_data = first.json()
    assert first_data["task"] == "send_email"
    assert first_data["queue"] == "emails"
    assert first_data["state"] == JobState.QUEUED
    assert first_data["priority"] == 5
    assert first_data["payload"] == {"to": "buyer@example.com"}

    second = auth_client.post(
        "/api/v1/jobs",
        {**payload, "task": "mutated_task", "payload": {"to": "other@example.com"}},
        format="json",
    )
    assert second.status_code == 200
    second_data = second.json()
    assert second_data["id"] == first_data["id"]
    assert second_data["task"] == "send_email"
    assert second_data["payload"] == {"to": "buyer@example.com"}
    assert Job.objects.count() == 1


@pytest.mark.django_db
def test_post_job_validation_errors(auth_client: APIClient) -> None:
    """Invalid job payloads return consistent 400 error envelopes."""
    resp_missing_task = auth_client.post("/api/v1/jobs", {"payload": {}}, format="json")
    assert resp_missing_task.status_code == 400
    assert resp_missing_task.json()["error"]["code"] == "validation_error"

    resp_bad_payload = auth_client.post(
        "/api/v1/jobs",
        {"task": "send_email", "payload": ["not", "an", "object"]},
        format="json",
    )
    assert resp_bad_payload.status_code == 400

    resp_naive_dt = auth_client.post(
        "/api/v1/jobs",
        {"task": "send_email", "run_at": "2026-12-01T10:00:00"},
        format="json",
    )
    assert resp_naive_dt.status_code == 400

    resp_both_delay_and_run_at = auth_client.post(
        "/api/v1/jobs",
        {
            "task": "send_email",
            "run_at": "2026-12-01T10:00:00Z",
            "delay_seconds": 10,
        },
        format="json",
    )
    assert resp_both_delay_and_run_at.status_code == 400


@pytest.mark.django_db
def test_bulk_enqueue_limit_and_duplicate_idempotency(auth_client: APIClient) -> None:
    """Bulk enqueue rejects >1,000 items and deduplicates matching keys cleanly."""
    too_many = {"jobs": [{"task": "t", "payload": {"i": i}} for i in range(1001)]}
    resp_too_many = auth_client.post("/api/v1/jobs/bulk", too_many, format="json")
    assert resp_too_many.status_code == 400
    assert Job.objects.count() == 0

    resp_empty = auth_client.post("/api/v1/jobs/bulk", {"jobs": []}, format="json")
    assert resp_empty.status_code == 400

    bulk_resp = auth_client.post(
        "/api/v1/jobs/bulk",
        {
            "jobs": [
                {"task": "send_email", "payload": {"n": 1}, "idempotency_key": "dup-1"},
                {"task": "send_email", "payload": {"n": 2}, "idempotency_key": "dup-1"},
                {"task": "send_email", "payload": {"n": 3}},
            ]
        },
        format="json",
    )
    assert bulk_resp.status_code == 201
    data = bulk_resp.json()
    assert data["count"] == 3
    assert data["created_count"] == 2
    assert data["deduplicated_count"] == 1
    assert data["jobs"][0]["created"] is True
    assert data["jobs"][1]["created"] is False
    assert data["jobs"][2]["created"] is True
    assert data["jobs"][0]["id"] == data["jobs"][1]["id"]
    assert data["jobs"][2]["id"] != data["jobs"][0]["id"]
    assert Job.objects.count() == 2


@pytest.mark.django_db(transaction=True)
def test_bulk_enqueue_rolls_back_atomically_on_mid_batch_db_failure(
    auth_client: APIClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Mid-batch PostgreSQL failure inside atomic() rolls back earlier jobs and new queues."""
    calls = 0

    def failing_second_insert(*args: Any, **kwargs: Any) -> tuple[Job, bool]:
        nonlocal calls
        calls += 1
        if calls == 1:
            return enqueue_with_status(*args, **kwargs)
        # Execute a real PostgreSQL check-constraint violation inside the active transaction.
        with connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO forge_job (
                    id, queue, task, payload, state, priority, run_at,
                    attempts, max_attempts, timeout_s, cancel_requested, created_at
                )
                VALUES (
                    gen_random_uuid(), 'rollback-batch-q', 't', '{}'::jsonb, 'queued',
                    0, NOW(), 0, 0, 300, FALSE, NOW()
                )
                """
            )
        raise AssertionError("Expected PostgreSQL IntegrityError")

    monkeypatch.setattr("api.views.enqueue_with_status", failing_second_insert)

    resp = auth_client.post(
        "/api/v1/jobs/bulk",
        {
            "jobs": [
                {"task": "send_email", "payload": {"n": 1}, "queue": "rollback-batch-q"},
                {"task": "send_email", "payload": {"n": 2}, "queue": "rollback-batch-q"},
            ]
        },
        format="json",
    )
    assert resp.status_code == 500
    assert calls == 2
    assert Job.objects.count() == 0
    assert Queue.objects.filter(name="rollback-batch-q").count() == 0


@pytest.mark.django_db
def test_single_and_bulk_enqueue_run_at_timezone_validation(auth_client: APIClient) -> None:
    """Both single and bulk enqueue reject naive run_at and normalize offsets to UTC."""
    naive_bulk = auth_client.post(
        "/api/v1/jobs/bulk",
        {
            "jobs": [
                {"task": "send_email", "run_at": "2026-12-01T10:00:00Z"},
                {"task": "send_email", "run_at": "2026-12-01T10:00:00"},
            ]
        },
        format="json",
    )
    assert naive_bulk.status_code == 400
    assert naive_bulk.json()["error"]["code"] == "validation_error"
    assert Job.objects.count() == 0

    single_offset = auth_client.post(
        "/api/v1/jobs",
        {"task": "send_email", "run_at": "2026-12-01T15:30:00+05:30"},
        format="json",
    )
    assert single_offset.status_code == 201
    assert single_offset.json()["run_at"] == "2026-12-01T10:00:00Z"

    bulk_offset = auth_client.post(
        "/api/v1/jobs/bulk",
        {
            "jobs": [
                {"task": "send_email", "run_at": "2026-12-01T15:30:00+05:30"},
            ]
        },
        format="json",
    )
    assert bulk_offset.status_code == 201
    assert bulk_offset.json()["jobs"][0]["run_at"] == "2026-12-01T10:00:00Z"


@pytest.mark.django_db
def test_list_jobs_filtering_and_keyset_pagination_without_offset(
    auth_client: APIClient,
) -> None:
    """GET /api/v1/jobs supports filters and UUIDv7 keyset cursor without OFFSET."""
    j1 = enqueue("send_email", {"i": 1}, queue="emails")
    j2 = enqueue("resize_image", {"i": 2}, queue="images")
    j3 = enqueue("send_email", {"i": 3}, queue="emails")
    j4 = enqueue("send_email", {"i": 4}, queue="emails")

    old_time = datetime.now(tz=UTC) - timedelta(hours=2)
    Job.objects.filter(pk=j1.pk).update(created_at=old_time, state=JobState.SUCCEEDED)
    Job.objects.filter(pk=j2.pk).update(state=JobState.DEAD)

    # Filter by queue, state, task, and created_after
    filtered = auth_client.get(
        "/api/v1/jobs",
        {
            "queue": "emails",
            "state": JobState.QUEUED,
            "task": "send_email",
            "created_after": (datetime.now(tz=UTC) - timedelta(minutes=10)).isoformat(),
        },
    )
    assert filtered.status_code == 200
    ids = [item["id"] for item in filtered.json()["results"]]
    assert ids == [str(j4.id), str(j3.id)]

    # Keyset cursor pagination without OFFSET
    with CaptureQueriesContext(connection) as queries:
        page1 = auth_client.get("/api/v1/jobs", {"limit": 2})
        assert page1.status_code == 200
        p1_data = page1.json()
        assert len(p1_data["results"]) == 2
        assert p1_data["has_more"] is True
        assert p1_data["next_cursor"] == p1_data["results"][-1]["id"]

        page2 = auth_client.get("/api/v1/jobs", {"limit": 2, "cursor": p1_data["next_cursor"]})
        assert page2.status_code == 200
        p2_data = page2.json()
        assert len(p2_data["results"]) == 2
        assert p2_data["has_more"] is False
        assert p2_data["next_cursor"] is None

    sql_statements = [q["sql"].upper() for q in queries]
    assert not any("OFFSET" in sql for sql in sql_statements)

    seen_ids = [r["id"] for r in p1_data["results"] + p2_data["results"]]
    assert seen_ids == [str(j4.id), str(j3.id), str(j2.id), str(j1.id)]

    # Malformed cursor and oversized limit rejected
    assert auth_client.get("/api/v1/jobs", {"cursor": "not-a-uuid"}).status_code == 400
    assert auth_client.get("/api/v1/jobs", {"limit": 101}).status_code == 400
    assert auth_client.get("/api/v1/jobs", {"limit": 0}).status_code == 400


@pytest.mark.django_db
def test_get_job_detail_and_not_found(auth_client: APIClient) -> None:
    """GET /api/v1/jobs/{id} returns job details or consistent 404/400 errors."""
    job = enqueue("send_email", {"to": "u@example.com"})

    ok = auth_client.get(f"/api/v1/jobs/{job.id}")
    assert ok.status_code == 200
    assert ok.json()["id"] == str(job.id)
    assert ok.json()["task"] == "send_email"

    missing = auth_client.get("/api/v1/jobs/00000000-0000-7000-8000-000000000000")
    assert missing.status_code == 404
    assert missing.json()["error"]["code"] == "not_found"

    invalid = auth_client.get("/api/v1/jobs/not-a-uuid")
    assert invalid.status_code == 400


@pytest.mark.django_db
def test_list_queues_aggregates_counts(auth_client: APIClient) -> None:
    """GET /api/v1/queues returns queue configs and per-state job counts."""
    q_emails = Queue.objects.create(name="emails", paused=True, default_priority=5)
    j1 = enqueue("send_email", {"a": 1}, queue=q_emails.name)
    j2 = enqueue("send_email", {"a": 2}, queue=q_emails.name)
    Job.objects.filter(pk=j2.pk).update(state=JobState.DEAD)
    enqueue("resize_image", {"b": 1}, queue="images")

    resp = auth_client.get("/api/v1/queues")
    assert resp.status_code == 200
    rows: dict[str, dict[str, Any]] = {row["name"]: row for row in resp.json()["results"]}

    assert rows["emails"]["paused"] is True
    assert rows["emails"]["default_priority"] == 5
    assert rows["emails"]["counts"] == {
        "queued": 1,
        "running": 0,
        "succeeded": 0,
        "dead": 1,
        "cancelled": 0,
    }
    assert rows["images"]["counts"]["queued"] == 1
    assert str(j1.id)  # keep reference explicit
