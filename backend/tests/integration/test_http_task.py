"""Integration tests for http_callback execution inside PostgreSQL queue lifecycle."""

from __future__ import annotations

from unittest.mock import patch

import httpx
import pytest

from forge.enqueue import enqueue
from forge.http_task import compute_webhook_signature, register_builtin_tasks
from forge.models import JobState
from forge.registry import clear_registry, get_task
from forge.sql import claim_jobs
from forge.worker.executor import ExecutionOutcome, execute_job


@pytest.mark.django_db
def test_http_callback_job_retries_on_5xx_and_fails_permanently_on_4xx(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Registered http_callback integrates with claim/executor retry and DLQ policies."""
    clear_registry()
    register_builtin_tasks()
    monkeypatch.setenv("TASKFORGE_WEBHOOK_SECRET", "integration-hmac-secret")

    try:
        assert get_task("http_callback").name == "http_callback"
        seen_signatures: list[str] = []

        def flaky_transport(request: httpx.Request) -> httpx.Response:
            seen_signatures.append(request.headers["X-TaskForge-Signature"])
            assert request.headers["X-TaskForge-Signature"] == compute_webhook_signature(
                "integration-hmac-secret",
                request.content,
            )
            if len(seen_signatures) == 1:
                return httpx.Response(502, text="bad gateway")
            return httpx.Response(200, json={"ok": True})

        job_retry = enqueue(
            "http_callback",
            {"url": "https://example.com/webhook", "method": "POST", "body": {"order_id": 99}},
            max_attempts=3,
        )
        with (
            patch("forge.http_task._default_resolver", return_value=["93.184.216.34"]),
            patch(
                "forge.http_task._build_client",
                side_effect=lambda *args, **kwargs: httpx.Client(
                    transport=httpx.MockTransport(flaky_transport)
                ),
            ),
        ):
            claimed1 = claim_jobs(["default"], worker_id="w-http", limit=1)
            res1 = execute_job(claimed1[0])
            assert res1.outcome == ExecutionOutcome.RETRY_SCHEDULED
            job_retry.refresh_from_db()
            assert job_retry.state == JobState.QUEUED

            # Force immediate eligibility for attempt 2
            job_retry.run_at = job_retry.created_at
            job_retry.save(update_fields=["run_at"])

            claimed2 = claim_jobs(["default"], worker_id="w-http", limit=1)
            res2 = execute_job(claimed2[0])
            assert res2.outcome == ExecutionOutcome.SUCCEEDED
            job_retry.refresh_from_db()
            assert job_retry.state == JobState.SUCCEEDED
            assert job_retry.result is not None
            assert job_retry.result["status_code"] == 200

        job_perm = enqueue(
            "http_callback",
            {"url": "https://example.com/webhook", "method": "POST", "body": {"bad": True}},
            max_attempts=3,
        )
        with (
            patch("forge.http_task._default_resolver", return_value=["93.184.216.34"]),
            patch(
                "forge.http_task._build_client",
                side_effect=lambda *args, **kwargs: httpx.Client(
                    transport=httpx.MockTransport(
                        lambda req: httpx.Response(422, text="invalid payload")
                    )
                ),
            ),
        ):
            claimed_perm = claim_jobs(["default"], worker_id="w-http", limit=1)
            res_perm = execute_job(claimed_perm[0])
            assert res_perm.outcome == ExecutionOutcome.DEAD
            job_perm.refresh_from_db()
            assert job_perm.state == JobState.DEAD
    finally:
        clear_registry()
