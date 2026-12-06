"""Django management command to run a TaskForge worker process."""

from __future__ import annotations

import signal
from typing import Any

from django.core.management.base import BaseCommand, CommandParser

from forge.events import PostgresJobListener, get_embedded_wakeup_event, get_forge_mode
from forge.worker.heartbeat import (
    DEFAULT_HEARTBEAT_INTERVAL_SECONDS,
    DEFAULT_LEASE_SECONDS,
    DEFAULT_REAPER_INTERVAL_SECONDS,
)
from forge.worker.runner import WorkerRunner
from forge.worker.shutdown import DEFAULT_SHUTDOWN_TIMEOUT_SECONDS


class Command(BaseCommand):
    """Start a TaskForge worker polling one or more PostgreSQL queues."""

    help = "Run a TaskForge worker process."

    def add_arguments(self, parser: CommandParser) -> None:
        parser.add_argument(
            "--queues",
            type=str,
            default="default",
            help="Comma-separated list of queue names to subscribe to (default: default).",
        )
        parser.add_argument(
            "--concurrency",
            type=int,
            default=4,
            help="Maximum number of concurrent job execution threads (default: 4).",
        )
        parser.add_argument(
            "--poll-interval",
            type=float,
            default=0.5,
            help="Idle polling interval in seconds (default: 0.5).",
        )
        parser.add_argument(
            "--lease-s",
            type=int,
            default=DEFAULT_LEASE_SECONDS,
            help="Job lease duration in seconds (default: 30).",
        )
        parser.add_argument(
            "--heartbeat-interval",
            type=float,
            default=DEFAULT_HEARTBEAT_INTERVAL_SECONDS,
            help="Heartbeat interval in seconds (default: 10.0).",
        )
        parser.add_argument(
            "--reaper-interval",
            type=float,
            default=DEFAULT_REAPER_INTERVAL_SECONDS,
            help="Expired lease reaper interval in seconds (default: 15.0).",
        )
        parser.add_argument(
            "--shutdown-timeout",
            type=float,
            default=DEFAULT_SHUTDOWN_TIMEOUT_SECONDS,
            help="Graceful shutdown wait timeout in seconds (default: 25.0).",
        )
        parser.add_argument(
            "--worker-id",
            type=str,
            default=None,
            help="Optional explicit worker identifier.",
        )

    def handle(self, *args: Any, **options: Any) -> None:
        raw_queues: str = options["queues"]
        queues = [q.strip() for q in raw_queues.split(",") if q.strip()]
        concurrency: int = options["concurrency"]
        poll_interval: float = options["poll_interval"]
        lease_s: int = options["lease_s"]
        heartbeat_interval: float = options["heartbeat_interval"]
        reaper_interval: float = options["reaper_interval"]
        shutdown_timeout: float = options["shutdown_timeout"]
        worker_id: str | None = options["worker_id"]

        mode = get_forge_mode()
        listener: PostgresJobListener | None = None
        if mode == "distributed":
            listener = PostgresJobListener()
            wakeup_event = listener.wakeup_event
        else:
            wakeup_event = get_embedded_wakeup_event()

        runner = WorkerRunner(
            queues=queues,
            concurrency=concurrency,
            worker_id=worker_id,
            poll_interval_s=poll_interval,
            lease_s=lease_s,
            heartbeat_interval_s=heartbeat_interval,
            reaper_interval_s=reaper_interval,
            shutdown_timeout_s=shutdown_timeout,
            wakeup_event=wakeup_event,
        )

        def _handle_signal(signum: int, frame: Any) -> None:
            self.stdout.write(f"Received signal {signum}, shutting down worker cleanly...")
            runner.stop(wait=False)

        previous_int = signal.getsignal(signal.SIGINT)
        previous_term = signal.getsignal(signal.SIGTERM)
        signal.signal(signal.SIGINT, _handle_signal)
        signal.signal(signal.SIGTERM, _handle_signal)
        try:
            self.stdout.write(
                f"Starting TaskForge worker {runner.worker_id} "
                f"mode={mode} on queues={list(runner.queues)} concurrency={runner.concurrency}"
            )
            if listener is not None:
                listener.start()
            runner.run()
        finally:
            if listener is not None:
                listener.stop()
            signal.signal(signal.SIGINT, previous_int)
            signal.signal(signal.SIGTERM, previous_term)
