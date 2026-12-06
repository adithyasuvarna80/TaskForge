"""Integration tests for FORGE_MODE=embedded vs FORGE_MODE=distributed (Prompt 4.5)."""

from __future__ import annotations

import asyncio
import threading
import time
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from django.db import close_old_connections

from config.asgi import application as asgi_application
from forge.embedded import EmbeddedRuntime
from forge.enqueue import enqueue
from forge.events import PostgresJobListener, get_embedded_wakeup_event, get_forge_mode
from forge.models import Job, JobState
from forge.registry import JobContext, clear_registry, task
from forge.worker.runner import WorkerRunner


@pytest.mark.django_db(transaction=True)
def test_embedded_mode_wakes_via_event_without_aggressive_polling_and_handles_delays(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """In embedded mode, enqueue wakes sleeping worker immediately via threading.Event."""
    monkeypatch.setenv("FORGE_MODE", "embedded")
    assert get_forge_mode() == "embedded"
    clear_registry()
    wakeup_event = get_embedded_wakeup_event()
    wakeup_event.clear()

    processed: list[str] = []
    done_event = threading.Event()

    @task("embedded_echo", queue="default")
    def _echo(ctx: JobContext, payload: dict[str, Any]) -> dict[str, Any]:
        processed.append(str(payload["msg"]))
        if len(processed) >= 2:
            done_event.set()
        return {"echo": payload["msg"]}

    # Use a long 30s idle poll to prove wakeup relies on Event, not fast polling.
    runtime = EmbeddedRuntime(
        queues=["default"],
        concurrency=2,
        idle_poll_interval_s=30.0,
        scheduler_poll_interval_s=30.0,
    )
    runtime.start()
    try:
        # Wait briefly so worker enters idle sleep on wakeup_event
        time.sleep(0.25)

        t0 = time.monotonic()
        j1 = enqueue("embedded_echo", {"msg": "immediate"})
        # Should wake and finish well under 30s!
        for _ in range(40):
            j1.refresh_from_db()
            if j1.state == JobState.SUCCEEDED:
                break
            time.sleep(0.05)
        assert j1.state == JobState.SUCCEEDED
        assert (time.monotonic() - t0) < 5.0

        # Delayed job wakes accurately near its run_at time (<2s) despite 30s idle poll!
        j2 = enqueue("embedded_echo", {"msg": "delayed"}, delay_seconds=0.6)
        assert done_event.wait(timeout=5.0)
        for _ in range(40):
            j2.refresh_from_db()
            if j2.state == JobState.SUCCEEDED:
                break
            time.sleep(0.05)
        assert j2.state == JobState.SUCCEEDED
        assert processed == ["immediate", "delayed"]
    finally:
        runtime.stop(wait=True)
        clear_registry()
        Job.objects.all().delete()
        close_old_connections()


@pytest.mark.django_db(transaction=True)
def test_distributed_mode_uses_postgres_notify_and_listen(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """In distributed mode, enqueue emits NOTIFY and PostgresJobListener wakes WorkerRunner."""
    monkeypatch.setenv("FORGE_MODE", "distributed")
    assert get_forge_mode() == "distributed"
    clear_registry()

    done_event = threading.Event()

    @task("dist_task", queue="default")
    def _dist(ctx: JobContext, payload: dict[str, Any]) -> dict[str, Any]:
        done_event.set()
        return {"mode": "distributed"}

    listener = PostgresJobListener()
    runner = WorkerRunner(
        queues=["default"],
        concurrency=1,
        poll_interval_s=30.0,
        heartbeat_interval_s=5.0,
        reaper_interval_s=10.0,
        shutdown_timeout_s=2.0,
        wakeup_event=listener.wakeup_event,
    )
    worker_thread = threading.Thread(target=runner.run, daemon=True)
    listener.start()
    worker_thread.start()
    try:
        time.sleep(0.3)
        t0 = time.monotonic()
        job = enqueue("dist_task", {"ok": 1})
        assert done_event.wait(timeout=5.0)
        assert (time.monotonic() - t0) < 5.0

        for _ in range(20):
            job.refresh_from_db()
            if job.state == JobState.SUCCEEDED:
                break
            time.sleep(0.05)
        assert job.state == JobState.SUCCEEDED
    finally:
        runner.stop(wait=True)
        worker_thread.join(timeout=5.0)
        listener.stop()
        clear_registry()
        Job.objects.all().delete()
        close_old_connections()


def test_asgi_lifespan_starts_embedded_runtime_only_in_embedded_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ASGI lifespan starts/stops EmbeddedRuntime in embedded mode and skips in distributed."""

    async def _run_lifespan() -> list[dict[str, Any]]:
        incoming = iter(
            [
                {"type": "lifespan.startup"},
                {"type": "lifespan.shutdown"},
            ]
        )
        sent: list[dict[str, Any]] = []

        async def receive() -> dict[str, Any]:
            return next(incoming)

        async def send(msg: dict[str, Any]) -> None:
            sent.append(msg)

        await asgi_application({"type": "lifespan"}, receive, send)
        return sent

    monkeypatch.setenv("FORGE_MODE", "distributed")
    with (
        patch("api.ws_relay.WebSocketEventBridge"),
        patch("forge.embedded.EmbeddedRuntime") as mock_runtime_cls,
    ):
        sent_dist = asyncio.run(_run_lifespan())
        assert [m["type"] for m in sent_dist] == [
            "lifespan.startup.complete",
            "lifespan.shutdown.complete",
        ]
        mock_runtime_cls.assert_not_called()

    monkeypatch.setenv("FORGE_MODE", "embedded")
    mock_instance = MagicMock()
    with (
        patch("api.ws_relay.WebSocketEventBridge"),
        patch("forge.embedded.EmbeddedRuntime", return_value=mock_instance) as mock_runtime_cls,
    ):
        sent_emb = asyncio.run(_run_lifespan())
        assert [m["type"] for m in sent_emb] == [
            "lifespan.startup.complete",
            "lifespan.shutdown.complete",
        ]
        mock_runtime_cls.assert_called_once()
        mock_instance.start.assert_called_once()
        mock_instance.stop.assert_called_once_with(wait=True)


def test_embedded_runtime_defaults_and_env_queues(monkeypatch: pytest.MonkeyPatch) -> None:
    """EmbeddedRuntime defaults to default,emails,critical and honors FORGE_WORKER_QUEUES."""
    monkeypatch.delenv("FORGE_WORKER_QUEUES", raising=False)
    default_runtime = EmbeddedRuntime()
    assert default_runtime.worker.queues == ("default", "emails", "critical")

    monkeypatch.setenv("FORGE_WORKER_QUEUES", "payments, emails, ")
    env_runtime = EmbeddedRuntime()
    assert env_runtime.worker.queues == ("payments", "emails")
