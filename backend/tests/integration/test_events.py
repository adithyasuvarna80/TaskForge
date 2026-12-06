"""Integration tests for Phase 5.1 event bus (embedded and distributed NOTIFY)."""

from __future__ import annotations

import os
import threading
import time
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from django.db import close_old_connections, transaction

from forge.enqueue import enqueue
from forge.events import (
    PostgresEventRelay,
    get_forge_mode,
    subscribe_events,
    unsubscribe_events,
)
from forge.models import Job, Worker
from forge.sql import (
    ack_job_failed,
    ack_job_succeeded,
    claim_jobs,
    reap_expired_leases,
    register_worker,
    update_worker_heartbeat,
)


@pytest.mark.django_db(transaction=True)
def test_embedded_event_bus_publishes_all_lifecycle_events_without_payload_leaks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Embedded mode publishes created, updated, completed, failed, and heartbeat events."""
    monkeypatch.setenv("FORGE_MODE", "embedded")
    assert get_forge_mode() == "embedded"

    captured: list[dict[str, Any]] = []
    subscribe_events(captured.append)
    try:
        j1 = enqueue("send_email", {"secret_token": "super-secret-value"})
        claim_jobs(["default"], worker_id="w-ev-1", limit=1)
        ack_job_succeeded(j1.id, 1, result={"private_result": "hidden"})

        j2 = enqueue("flaky_task", {"password": "secret-password"}, max_attempts=1)
        claim_jobs(["default"], worker_id="w-ev-1", limit=1)
        ack_job_failed(j2.id, 1, error="downstream timeout")

        register_worker(
            "w-ev-1",
            hostname="host-1",
            pid=os.getpid(),
            queues=["default"],
            concurrency=2,
        )
        update_worker_heartbeat("w-ev-1", active_jobs=1)

        event_types = [ev["type"] for ev in captured]
        assert "job_created" in event_types
        assert "job_updated" in event_types
        assert "job_completed" in event_types
        assert "job_failed" in event_types
        assert "worker_heartbeat" in event_types

        serialized_all = str(captured)
        assert "super-secret-value" not in serialized_all
        assert "secret-password" not in serialized_all
        assert "private_result" not in serialized_all
    finally:
        unsubscribe_events(captured.append)
        Job.objects.all().delete()
        Worker.objects.all().delete()
        close_old_connections()


@pytest.mark.django_db(transaction=True)
def test_event_publication_respects_rollback_and_broken_subscribers_never_break_durability(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Subscriber errors and rolled-back transactions never compromise PostgreSQL durability."""
    monkeypatch.setenv("FORGE_MODE", "embedded")

    received: list[dict[str, Any]] = []

    def failing_listener(event: dict[str, Any]) -> None:
        raise RuntimeError("broken consumer")

    subscribe_events(failing_listener)
    subscribe_events(received.append)
    try:
        # Rolled-back transaction must NOT emit job_created
        try:
            with transaction.atomic():
                enqueue("rollback_task", {"x": 1})
                raise ValueError("force rollback")
        except ValueError:
            pass
        assert received == []

        # Broken listener must NOT prevent durable enqueue
        durable = enqueue("durable_task", {"x": 2})
        assert Job.objects.filter(pk=durable.pk).exists()
        assert len(received) == 1
        assert received[0]["type"] == "job_created"
        assert received[0]["job_id"] == str(durable.id)
    finally:
        unsubscribe_events(failing_listener)
        unsubscribe_events(received.append)
        Job.objects.all().delete()
        close_old_connections()


@pytest.mark.django_db(transaction=True)
def test_distributed_event_bus_relays_notify_events_and_handles_missing_listeners(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Distributed mode emits PostgreSQL NOTIFY on taskforge_events and survives no listeners."""
    monkeypatch.setenv("FORGE_MODE", "distributed")
    assert get_forge_mode() == "distributed"

    # Enqueue with zero listeners running must succeed cleanly.
    orphan = enqueue("orphan_event_task", {"ok": True})
    assert Job.objects.filter(pk=orphan.pk).exists()

    received: list[dict[str, Any]] = []
    got_completed = threading.Event()
    got_reap = threading.Event()

    def on_event(ev: dict[str, Any]) -> None:
        received.append(ev)
        if ev.get("type") == "job_completed":
            got_completed.set()
        if ev.get("type") == "job_updated" and ev.get("reason") == "lease_expired":
            got_reap.set()

    relay = PostgresEventRelay(on_event=on_event, notify_timeout_s=0.1)
    relay.start()
    try:
        time.sleep(0.25)
        j = enqueue("dist_ev_task", {"secret": "never-sent"})
        claim_jobs(["default"], worker_id="w-dist-ev", limit=2)
        ack_job_succeeded(j.id, 1, result={"done": True})
        assert got_completed.wait(timeout=5.0)

        # Claim orphan, expire its lease, and reap to verify lease_expired update notification
        Job.objects.filter(pk=orphan.pk, state="running").update(
            lease_expires_at=datetime.now(tz=UTC) - timedelta(seconds=10)
        )
        reap_expired_leases(limit=10)
        assert got_reap.wait(timeout=5.0)

        types = {ev["type"] for ev in received}
        assert {"job_created", "job_updated", "job_completed"}.issubset(types)
        assert "never-sent" not in str(received)
    finally:
        relay.stop()
        Job.objects.all().delete()
        Worker.objects.all().delete()
        close_old_connections()
