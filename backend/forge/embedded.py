"""Embedded worker and scheduler runtime for single-process FORGE_MODE=embedded.

Execution mode differences and limitations:
    - ``FORGE_MODE=embedded`` runs ``WorkerRunner`` and ``SchedulerService`` inside
      the API process, waking on an in-process ``threading.Event`` when jobs are
      enqueued or replayed and sleeping until the next delayed job or schedule
      when idle. It **requires** a single Uvicorn worker process (``--workers 1``);
      multiple API processes will not share the in-process wakeup event.
    - ``FORGE_MODE=distributed`` runs standalone ``forge_worker`` and
      ``forge_scheduler`` processes using PostgreSQL ``LISTEN/NOTIFY`` wakeups,
      low-frequency delayed-job polling, and session advisory locks, allowing
      horizontal multi-process/multi-host scaling.
"""

from __future__ import annotations

import os
import threading
from collections.abc import Sequence

import structlog

from forge.events import get_embedded_wakeup_event
from forge.scheduler.leader import SchedulerService
from forge.worker.runner import WorkerRunner

logger = structlog.get_logger("forge.embedded")


class EmbeddedRuntime:
    """Manages in-process worker and scheduler threads under ``FORGE_MODE=embedded``."""

    def __init__(
        self,
        *,
        queues: Sequence[str] | None = None,
        concurrency: int = 4,
        idle_poll_interval_s: float = 15.0,
        scheduler_poll_interval_s: float = 5.0,
        enable_scheduler: bool = True,
        shutdown_timeout_s: float = 10.0,
    ) -> None:
        if queues is None:
            raw_queues = os.environ.get("FORGE_WORKER_QUEUES", "default,emails,critical")
            resolved_queues: tuple[str, ...] = tuple(
                q.strip() for q in raw_queues.split(",") if q.strip()
            ) or ("default", "emails", "critical")
        else:
            resolved_queues = tuple(queues)

        self._wakeup_event = get_embedded_wakeup_event()
        self.worker = WorkerRunner(
            queues=resolved_queues,
            concurrency=concurrency,
            worker_id=f"embedded-{os.getpid()}",
            poll_interval_s=idle_poll_interval_s,
            shutdown_timeout_s=shutdown_timeout_s,
            wakeup_event=self._wakeup_event,
            include_schedules_in_wakeup=enable_scheduler,
        )
        self.scheduler: SchedulerService | None = (
            SchedulerService(poll_interval_s=scheduler_poll_interval_s)
            if enable_scheduler
            else None
        )
        self._worker_thread: threading.Thread | None = None
        self._scheduler_thread: threading.Thread | None = None

    def start(self) -> None:
        """Start embedded worker and optional cron scheduler daemon threads."""
        if self._worker_thread is None or not self._worker_thread.is_alive():
            self._worker_thread = threading.Thread(
                target=self.worker.run,
                name="forge-embedded-worker",
                daemon=True,
            )
            self._worker_thread.start()

        if self.scheduler is not None and (
            self._scheduler_thread is None or not self._scheduler_thread.is_alive()
        ):
            self._scheduler_thread = threading.Thread(
                target=self.scheduler.run,
                name="forge-embedded-scheduler",
                daemon=True,
            )
            self._scheduler_thread.start()

        logger.info("embedded_runtime_started", queues=list(self.worker.queues))

    def stop(self, *, wait: bool = True) -> None:
        """Stop embedded scheduler and worker threads cleanly."""
        if self.scheduler is not None:
            self.scheduler.stop(wait=False)
        self._wakeup_event.set()
        self.worker.stop(wait=wait)
        if wait:
            if self._worker_thread is not None and self._worker_thread.is_alive():
                self._worker_thread.join(timeout=15.0)
            if self._scheduler_thread is not None and self._scheduler_thread.is_alive():
                self._scheduler_thread.join(timeout=10.0)
        self._worker_thread = None
        self._scheduler_thread = None
        logger.info("embedded_runtime_stopped")
