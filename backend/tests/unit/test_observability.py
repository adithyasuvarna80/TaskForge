"""Unit tests for structlog job fields and Sentry filtering/redaction (Prompt 7.4)."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import pytest
import sentry_sdk
import structlog

from forge.observability import (
    _before_send,
    capture_unexpected_worker_exception,
    scrub_sensitive_data,
)
from forge.registry import JobCancelledError, PermanentError, clear_registry, task
from forge.sql import ClaimedJob
from forge.worker.executor import ExecutionOutcome, execute_job


def test_scrub_sensitive_data_masks_nested_credentials() -> None:
    raw = {
        "api_key": "tf_live_12345",
        "headers": {"Authorization": "Bearer jwt-token", "Content-Type": "application/json"},
        "nested": [{"password": "secret-pw", "safe": "ok"}],
    }
    cleaned = scrub_sensitive_data(raw)
    assert cleaned["api_key"] == "[REDACTED]"
    assert cleaned["headers"]["Authorization"] == "[REDACTED]"
    assert cleaned["headers"]["Content-Type"] == "application/json"
    assert cleaned["nested"][0]["password"] == "[REDACTED]"
    assert cleaned["nested"][0]["safe"] == "ok"


def test_before_send_drops_permanent_and_cancelled_errors_and_scrubs() -> None:
    assert (
        _before_send(
            {"message": "perm"},
            {"exc_info": (PermanentError, PermanentError("bad"), None)},
        )
        is None
    )
    assert (
        _before_send(
            {"message": "cancel"},
            {"exc_info": (JobCancelledError, JobCancelledError("stop"), None)},
        )
        is None
    )

    kept = _before_send(
        {"extra": {"api_key": "tf_live_abc", "job_id": "123"}},
        {"exc_info": (RuntimeError, RuntimeError("boom"), None)},
    )
    assert kept is not None
    assert kept["extra"]["api_key"] == "[REDACTED]"
    assert kept["extra"]["job_id"] == "123"


def test_capture_unexpected_worker_exception_attaches_job_context_and_filters_permanent() -> None:
    captured: list[dict[str, Any]] = []

    class _CapturingTransport(sentry_sdk.transport.Transport):
        def capture_envelope(self, envelope: Any) -> None:
            for item in envelope:
                if item.headers.get("type") == "event" and isinstance(item.payload.bytes, dict):
                    captured.append(item.payload.bytes)
                elif item.headers.get("type") == "event":
                    payload = item.get_bytes()
                    import json

                    captured.append(json.loads(payload.decode("utf-8")))

    sentry_sdk.init(dsn="https://public@example.invalid/1", transport=_CapturingTransport())
    try:
        jid = uuid4()
        assert (
            capture_unexpected_worker_exception(
                PermanentError("validation error"),
                job_id=jid,
                task="demo_tasks.send_email",
                queue="emails",
                attempt=1,
                worker_id="w-1",
            )
            is False
        )
        assert len(captured) == 0

        assert (
            capture_unexpected_worker_exception(
                RuntimeError("unexpected db socket glitch"),
                job_id=jid,
                task="demo_tasks.flaky",
                queue="default",
                attempt=2,
                worker_id="w-1",
            )
            is True
        )
        sentry_sdk.flush()
        assert len(captured) == 1
        event = captured[0]
        assert event["tags"]["forge.task"] == "demo_tasks.flaky"
        assert event["tags"]["forge.worker_id"] == "w-1"
        assert event["contexts"]["forge_job"]["job_id"] == str(jid)
        assert event["contexts"]["forge_job"]["attempt"] == 2
    finally:
        sentry_sdk.init(dsn="")


def test_execute_job_emits_required_structlog_fields_without_payload_leak(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clear_registry()
    try:

        @task("obs.echo")
        def echo(ctx: Any, payload: dict[str, Any]) -> dict[str, Any]:
            return {"ok": True}

        monkeypatch.setattr("forge.worker.executor.is_job_cancel_requested", lambda _jid: False)
        monkeypatch.setattr(
            "forge.worker.executor.ack_job_succeeded",
            lambda _jid, _att, **_kw: True,
        )

        now = datetime.now(tz=UTC)
        jid = uuid4()
        claimed = ClaimedJob(
            id=jid,
            queue="emails",
            task="obs.echo",
            payload={"secret": "super-secret-value"},
            state="running",
            priority=0,
            run_at=now,
            attempts=2,
            max_attempts=3,
            timeout_s=30,
            worker_id="worker-obs-1",
            lease_expires_at=now,
            cancel_requested=False,
            created_at=now,
            started_at=now,
        )

        with structlog.testing.capture_logs() as logs:
            res = execute_job(claimed)

        assert res.outcome == ExecutionOutcome.SUCCEEDED
        assert len(logs) == 1
        entry = logs[0]
        assert entry["event"] == "job_succeeded"
        assert entry["job_id"] == str(jid)
        assert entry["task"] == "obs.echo"
        assert entry["queue"] == "emails"
        assert entry["attempt"] == 2
        assert entry["worker_id"] == "worker-obs-1"
        assert isinstance(entry["duration_ms"], float)
        assert "super-secret-value" not in str(entry)
    finally:
        clear_registry()
