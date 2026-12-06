"""Django management command to run the leader-elected TaskForge cron scheduler."""

from __future__ import annotations

import signal
from typing import Any

from django.core.management.base import BaseCommand, CommandParser

from forge.scheduler.leader import DEFAULT_SCHEDULER_LOCK_ID, SchedulerService


class Command(BaseCommand):
    """Run the TaskForge leader-elected cron scheduler process."""

    help = "Run the TaskForge leader-elected cron scheduler."

    def add_arguments(self, parser: CommandParser) -> None:
        parser.add_argument(
            "--poll-interval",
            type=float,
            default=1.0,
            help="Scheduler poll interval in seconds (default: 1.0).",
        )
        parser.add_argument(
            "--lock-id",
            type=int,
            default=DEFAULT_SCHEDULER_LOCK_ID,
            help="PostgreSQL advisory lock key for scheduler leader election.",
        )

    def handle(self, *args: Any, **options: Any) -> None:
        poll_interval: float = options["poll_interval"]
        lock_id: int = options["lock_id"]
        service = SchedulerService(poll_interval_s=poll_interval, lock_id=lock_id)

        def _handle_signal(signum: int, frame: Any) -> None:
            self.stdout.write(f"Received signal {signum}, stopping scheduler...")
            service.stop(wait=False)

        previous_int = signal.getsignal(signal.SIGINT)
        previous_term = signal.getsignal(signal.SIGTERM)
        signal.signal(signal.SIGINT, _handle_signal)
        signal.signal(signal.SIGTERM, _handle_signal)
        try:
            self.stdout.write(
                f"Starting TaskForge scheduler (lock_id={lock_id}, poll={poll_interval}s)"
            )
            service.run()
        finally:
            signal.signal(signal.SIGINT, previous_int)
            signal.signal(signal.SIGTERM, previous_term)
