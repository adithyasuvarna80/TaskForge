"""Graceful SIGTERM/SIGINT shutdown coordinator for TaskForge workers."""

from __future__ import annotations

import threading
import time
from concurrent.futures import wait as wait_futures
from uuid import UUID

import structlog

from forge.sql import release_job_on_shutdown, set_worker_status
from forge.worker.heartbeat import ActiveJobTracker, HeartbeatService, LeaseReaperService

logger = structlog.get_logger("forge.worker.shutdown")

DEFAULT_SHUTDOWN_TIMEOUT_SECONDS = 25.0


class ShutdownCoordinator:
    """Coordinates draining, in-flight job waiting, fenced release, and offline status."""

    def __init__(
        self,
        *,
        worker_id: str,
        tracker: ActiveJobTracker,
        stop_claiming_event: threading.Event,
        heartbeat_service: HeartbeatService | None = None,
        reaper_service: LeaseReaperService | None = None,
        timeout_s: float = DEFAULT_SHUTDOWN_TIMEOUT_SECONDS,
    ) -> None:
        if timeout_s < 0:
            raise ValueError("timeout_s must be non-negative.")

        self.worker_id = worker_id
        self.tracker = tracker
        self.stop_claiming_event = stop_claiming_event
        self.heartbeat_service = heartbeat_service
        self.reaper_service = reaper_service
        self.timeout_s = float(timeout_s)
        self._shutdown_lock = threading.Lock()
        self._completed = False

    def shutdown(self) -> list[UUID]:
        """Stop claiming, drain active jobs up to timeout, release leftovers, and go offline."""
        with self._shutdown_lock:
            if self._completed:
                return []

            self.stop_claiming_event.set()
            try:
                set_worker_status(self.worker_id, "draining")
            except Exception:
                logger.exception("worker_set_draining_failed", worker_id=self.worker_id)

            deadline = time.monotonic() + self.timeout_s
            while True:
                pending = [fut for fut in self.tracker.snapshot_futures() if not fut.done()]
                if not pending:
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                wait_futures(pending, timeout=remaining)

            if self.heartbeat_service is not None:
                self.heartbeat_service.stop()
            if self.reaper_service is not None:
                self.reaper_service.stop()

            released_ids: list[UUID] = []
            for job_id, attempt in self.tracker.active_leases():
                try:
                    outcome = release_job_on_shutdown(job_id, attempt, self.worker_id)
                    if outcome != "fenced":
                        released_ids.append(job_id)
                except Exception:
                    logger.exception(
                        "shutdown_release_failed",
                        worker_id=self.worker_id,
                        job_id=str(job_id),
                        attempt=attempt,
                    )
                finally:
                    self.tracker.mark_released(job_id, attempt)

            try:
                set_worker_status(self.worker_id, "offline")
            except Exception:
                logger.exception("worker_set_offline_failed", worker_id=self.worker_id)

            self._completed = True
            logger.info(
                "worker_graceful_shutdown_complete",
                worker_id=self.worker_id,
                released_count=len(released_ids),
            )
            return released_ids
