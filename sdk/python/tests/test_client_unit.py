"""Unit tests for the TaskForge Python SDK using httpx.MockTransport."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime, timedelta, timezone

import httpx
import pytest

from taskforge_client import (
    AuthenticationError,
    BulkEnqueueResult,
    ConnectionError as TaskForgeConnectionError,
    Job,
    JobList,
    NotFoundError,
    PermissionDeniedError,
    RateLimitError,
    ServerError,
    TaskForge,
    TimeoutError as TaskForgeTimeoutError,
    ValidationError,
)


def _sample_job_payload(job_id: str | None = None, **overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "id": job_id or str(uuid.uuid4()),
        "queue": "emails",
        "task": "send_email",
        "payload": {"to": "buyer@example.com"},
        "state": "queued",
        "priority": 5,
        "run_at": "2026-11-29T10:00:00Z",
        "attempts": 0,
        "max_attempts": 3,
        "timeout_s": 300,
        "idempotency_key": "order-1042",
        "worker_id": None,
        "lease_expires_at": None,
        "last_error": None,
        "result": None,
        "cancel_requested": False,
        "created_at": "2026-11-29T10:00:00Z",
        "started_at": None,
        "finished_at": None,
    }
    base.update(overrides)
    return base


def test_client_initialization_validation() -> None:
    """TaskForge validates base_url, api_key, and timeout on initialization."""
    with pytest.raises(ValueError):
        TaskForge(base_url="", api_key="tf_live_abc")

    with pytest.raises(ValueError):
        TaskForge(base_url="https://api.example.com", api_key="   ")

    with pytest.raises(ValueError):
        TaskForge(base_url="https://api.example.com", api_key="tf_live_abc", timeout=0)


def test_enqueue_sends_auth_header_and_parses_job() -> None:
    """enqueue() sends Bearer API key and returns a typed Job object."""
    seen: dict[str, object] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["auth"] = request.headers.get("Authorization")
        seen["url"] = str(request.url)
        seen["body"] = json.loads(request.content.decode("utf-8"))
        return httpx.Response(201, json=_sample_job_payload())

    transport = httpx.MockTransport(handler)
    with TaskForge(
        base_url="https://taskforge.example.com/",
        api_key="tf_live_secret_token",
        transport=transport,
    ) as tf:
        job = tf.enqueue(
            "send_email",
            {"to": "buyer@example.com"},
            queue="emails",
            priority=5,
            idempotency_key="order-1042",
        )

    assert seen["auth"] == "Bearer tf_live_secret_token"
    assert seen["url"] == "https://taskforge.example.com/api/v1/jobs"
    assert seen["body"] == {
        "task": "send_email",
        "payload": {"to": "buyer@example.com"},
        "queue": "emails",
        "priority": 5,
        "idempotency_key": "order-1042",
    }
    assert isinstance(job, Job)
    assert isinstance(job.id, uuid.UUID)
    assert job.queue == "emails"
    assert job.created_at.tzinfo == UTC


def test_bulk_enqueue_get_job_and_list_jobs() -> None:
    """Client supports bulk_enqueue, get_job, and list_jobs with query parameters."""
    job_1 = _sample_job_payload()
    job_2 = _sample_job_payload(task="resize_image", queue="images")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v1/jobs/bulk":
            return httpx.Response(
                201,
                json={
                    "count": 2,
                    "created_count": 1,
                    "deduplicated_count": 1,
                    "jobs": [
                        {**job_1, "created": True},
                        {**job_2, "created": False},
                    ],
                },
            )
        if request.url.path == f"/api/v1/jobs/{job_1['id']}":
            return httpx.Response(200, json=job_1)
        if request.url.path == "/api/v1/jobs":
            assert request.url.params["queue"] == "emails"
            assert request.url.params["state"] == "queued"
            assert request.url.params["limit"] == "10"
            return httpx.Response(
                200,
                json={"results": [job_1], "next_cursor": str(job_1["id"]), "has_more": True},
            )
        return httpx.Response(404, json={"error": {"code": "not_found", "message": "missing"}})

    with TaskForge(
        base_url="http://localhost:8000",
        api_key="tf_live_test",
        transport=httpx.MockTransport(handler),
    ) as tf:
        bulk = tf.bulk_enqueue(
            [
                {"task": "send_email", "payload": {"to": "a@example.com"}},
                {"task": "resize_image", "payload": {"id": 1}, "queue": "images"},
            ]
        )
        assert isinstance(bulk, BulkEnqueueResult)
        assert bulk.count == 2
        assert bulk.created_count == 1
        assert bulk.deduplicated_count == 1
        assert len(bulk.jobs) == 2
        assert bulk.jobs[0].created is True
        assert bulk.jobs[1].created is False

        fetched = tf.get_job(str(job_1["id"]))
        assert str(fetched.id) == job_1["id"]
        assert fetched.created is None

        listed = tf.list_jobs(
            queue="emails",
            state="queued",
            created_after=datetime(2026, 11, 29, 0, 0, tzinfo=UTC),
            limit=10,
        )
        assert isinstance(listed, JobList)
        assert listed.has_more is True
        assert listed.next_cursor == str(job_1["id"])
        assert len(listed.results) == 1


@pytest.mark.parametrize(
    ("status_code", "exc_cls"),
    [
        (400, ValidationError),
        (401, AuthenticationError),
        (403, PermissionDeniedError),
        (404, NotFoundError),
        (429, RateLimitError),
        (500, ServerError),
        (503, ServerError),
    ],
)
def test_http_error_mapping(status_code: int, exc_cls: type[Exception]) -> None:
    """HTTP error responses map to specific TaskForge SDK exceptions."""

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            status_code,
            json={"error": {"code": "err", "message": f"status {status_code}"}},
        )

    with TaskForge(
        base_url="http://localhost:8000",
        api_key="tf_live_test",
        transport=httpx.MockTransport(handler),
    ) as tf:
        with pytest.raises(exc_cls):
            tf.get_job(str(uuid.uuid4()))


def test_timeout_and_connection_errors() -> None:
    """Network timeouts and connection errors raise dedicated SDK exceptions."""

    def timeout_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out", request=request)

    with TaskForge(
        base_url="http://localhost:8000",
        api_key="tf_live_test",
        transport=httpx.MockTransport(timeout_handler),
    ) as tf:
        with pytest.raises(TaskForgeTimeoutError):
            tf.list_jobs()

    def connect_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    with TaskForge(
        base_url="http://localhost:8000",
        api_key="tf_live_test",
        transport=httpx.MockTransport(connect_handler),
    ) as tf:
        with pytest.raises(TaskForgeConnectionError):
            tf.list_jobs()


def test_sdk_rejects_naive_api_timestamps_and_defaults_legacy_bulk_fields() -> None:
    """Job.from_dict rejects naive API timestamps and defaults missing created metadata."""
    with pytest.raises(ValueError, match="timezone"):
        Job.from_dict(_sample_job_payload(created_at="2026-11-29T10:00:00"))

    legacy_bulk = BulkEnqueueResult.from_dict(
        {"count": 1, "jobs": [_sample_job_payload()]}
    )
    assert legacy_bulk.created_count is None
    assert legacy_bulk.deduplicated_count is None
    assert legacy_bulk.jobs[0].created is None


def test_sdk_validates_and_normalizes_outgoing_datetimes_to_utc() -> None:
    """Outgoing run_at, created_after, and created_before reject naive and normalize to UTC."""
    captured: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            captured.append({"body": json.loads(request.content.decode("utf-8"))})
            return httpx.Response(201, json=_sample_job_payload())
        captured.append({"params": dict(request.url.params)})
        return httpx.Response(200, json={"results": [], "next_cursor": None, "has_more": False})

    ist = timezone(timedelta(hours=5, minutes=30))
    aware_dt = datetime(2026, 11, 29, 15, 30, 0, tzinfo=ist)
    expected_utc_iso = "2026-11-29T10:00:00+00:00"

    with TaskForge(
        base_url="http://localhost:8000",
        api_key="tf_live_test",
        transport=httpx.MockTransport(handler),
    ) as tf:
        with pytest.raises(ValueError, match="timezone-aware"):
            tf.enqueue("send_email", {}, run_at=datetime(2026, 11, 29, 10, 0, 0))
        with pytest.raises(ValueError, match="timezone-aware"):
            tf.list_jobs(created_after=datetime(2026, 11, 29, 10, 0, 0))
        with pytest.raises(ValueError, match="timezone-aware"):
            tf.list_jobs(created_before=datetime(2026, 11, 29, 10, 0, 0))

        tf.enqueue("send_email", {}, run_at=aware_dt)
        tf.list_jobs(created_after=aware_dt, created_before=aware_dt)

    assert captured[0]["body"] == {
        "task": "send_email",
        "payload": {},
        "queue": "default",
        "run_at": expected_utc_iso,
    }
    assert captured[1]["params"] == {
        "created_after": expected_utc_iso,
        "created_before": expected_utc_iso,
    }
