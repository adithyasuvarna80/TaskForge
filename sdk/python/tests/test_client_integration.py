"""Integration tests for TaskForge Python SDK against a live TaskForge API."""

from __future__ import annotations

import os
import uuid

import pytest

from taskforge_client import AuthenticationError, NotFoundError, TaskForge


def _get_live_config() -> tuple[str, str]:
    base_url = os.environ.get("TASKFORGE_API_URL", "").strip()
    api_key = os.environ.get("TASKFORGE_API_KEY", "").strip()
    if not base_url or not api_key:
        pytest.skip("Set TASKFORGE_API_URL and TASKFORGE_API_KEY to run live SDK integration tests.")
    return base_url, api_key


def test_sdk_end_to_end_against_local_api() -> None:
    """SDK enqueues, bulk-enqueues, retrieves, and lists jobs against the live API."""
    base_url, api_key = _get_live_config()
    idem_key = f"sdk-it-{uuid.uuid4()}"

    with TaskForge(base_url=base_url, api_key=api_key, timeout=10.0) as tf:
        job = tf.enqueue(
            "send_email",
            {"to": "sdk-test@example.com"},
            queue="sdk-tests",
            priority=5,
            idempotency_key=idem_key,
        )
        dup = tf.enqueue(
            "send_email",
            {"to": "ignored@example.com"},
            queue="sdk-tests",
            idempotency_key=idem_key,
        )
        assert dup.id == job.id

        fetched = tf.get_job(job.id)
        assert fetched.id == job.id
        assert fetched.queue == "sdk-tests"

        bulk = tf.bulk_enqueue(
            [
                {"task": "send_email", "payload": {"n": 1}, "queue": "sdk-tests"},
                {"task": "send_email", "payload": {"n": 2}, "queue": "sdk-tests"},
            ]
        )
        assert bulk.count == 2
        assert bulk.created_count == 2
        assert bulk.deduplicated_count == 0
        assert all(item.created is True for item in bulk.jobs)

        listed = tf.list_jobs(queue="sdk-tests", limit=10)
        listed_ids = {item.id for item in listed.results}
        assert job.id in listed_ids

        with pytest.raises(NotFoundError):
            tf.get_job("00000000-0000-7000-8000-000000000000")

    with TaskForge(base_url=base_url, api_key="tf_live_invalid_key", timeout=5.0) as bad_tf:
        with pytest.raises(AuthenticationError):
            bad_tf.list_jobs()
