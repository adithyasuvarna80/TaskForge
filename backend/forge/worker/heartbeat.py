"""Active job tracking, periodic worker/job heartbeats, and expired lease reaping."""

from __future__ import annotations

import threading
from concurrent.futures import Future
from typing import Any
from uuid import UUID

import structlog
from django.db import connections

from forge.sql import (
    ReapResult,
    extend_worker_job_leases,
    reap_expired_leases,
    update_worker_heartbeat,
)

logger = structlog.get_logger("forge.worker.heartbeat")

DEFAULT_LEASE_SECONDS = 30
DEFAULT_HEARTBEAT_INTERVAL_SECONDS = 10.0
DEFAULT_REAPER_INTERVAL_SECONDS = 15.0


class ActiveJobTracker:
    """Thread-safe tracker shared between WorkerRunner, HeartbeatService, and shutdown."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._leases: dict[UUID, tuple[int, Future[Any]]] = {}
        self._futures: set[Future[Any]] = set()

    def add(self, job_id: UUID, attempt: int, future: Future[Any]) -> None:
        """Track a newly claimed running job attempt and its worker-pool future."""
        with self._lock:
            self._leases[job_id] = (attempt, future)
            self._futures.add(future)

    def remove(
        self,
        job_id: UUID,
        future: Future[Any],
        *,
        expected_attempt: int | None = None,
    ) -> None:
        """Remove a completed future, clearing lease tracking only if it owns the entry."""
        with self._lock:
            self._futures.discard(future)
            entry = self._leases.get(job_id)
            if entry is not None:
                current_attempt, current_future = entry
                attempt_matches = expected_attempt is None or current_attempt == expected_attempt
                if current_future is future and attempt_matches:
                    del self._leases[job_id]

    def mark_lease_lost(self, job_id: UUID, expected_attempt: int) -> None:
        """Stop lease renewals for a job whose lease was lost to reaping or fencing."""
        with self._lock:
            entry = self._leases.get(job_id)
            if entry is not None and entry[0] == expected_attempt:
                del self._leases[job_id]

    def mark_released(self, job_id: UUID, expected_attempt: int) -> None:
        """Stop lease renewals for a job released during graceful shutdown."""
        with self._lock:
            entry = self._leases.get(job_id)
            if entry is not None and entry[0] == expected_attempt:
                del self._leases[job_id]

    def active_leases(self) -> list[tuple[UUID, int]]:
        """Return a snapshot list of ``(job_id, attempt)`` pairs needing lease renewal."""
        with self._lock:
            return [(job_id, entry[0]) for job_id, entry in self._leases.items()]

    @property
    def running_count(self) -> int:
        """Return the number of futures currently occupying worker thread slots."""
        with self._lock:
            return len(self._futures)

    @property
    def leased_count(self) -> int:
        """Return the number of active jobs currently tracked for lease renewal."""
        with self._lock:
            return len(self._leases)

    def snapshot_futures(self) -> list[Future[Any]]:
        """Return a snapshot list of currently tracked futures."""
        with self._lock:
            return list(self._futures)

    def reap_completed_futures(self) -> list[Future[Any]]:
        """Remove and return futures that have already finished."""
        with self._lock:
            done = [fut for fut in self._futures if fut.done()]
            for fut in done:
                self._futures.discard(fut)
            return done


class HeartbeatService:
    """Periodic worker and active-job lease renewal loop (10s interval, 30s lease)."""

    def __init__(
        self,
        *,
        worker_id: str,
        tracker: ActiveJobTracker,
        interval_s: float = DEFAULT_HEARTBEAT_INTERVAL_SECONDS,
        lease_s: int = DEFAULT_LEASE_SECONDS,
    ) -> None:
        if interval_s <= 0:
            raise ValueError("interval_s must be positive.")
        if isinstance(lease_s, bool) or not isinstance(lease_s, int) or lease_s < 1:
            raise ValueError("lease_s must be an integer >= 1.")

        self.worker_id = worker_id
        self.tracker = tracker
        self.interval_s = float(interval_s)
        self.lease_s = lease_s

        self._stop_event = threading.Event()
        self._health_lock = threading.Lock()
        self._healthy = True
        self._thread: threading.Thread | None = None

    @property
    def is_healthy(self) -> bool:
        """Return whether the latest heartbeat succeeded and lease renewal can be trusted."""
        with self._health_lock:
            return self._healthy

    def _set_healthy(self, healthy: bool) -> None:
        with self._health_lock:
            was_healthy = self._healthy
            self._healthy = healthy
        if healthy and not was_healthy:
            logger.info("heartbeat_recovered", worker_id=self.worker_id)

    def beat_once(self) -> set[UUID]:
        """Execute one heartbeat cycle; keeps service alive and flags DB failures."""
        leases = self.tracker.active_leases()
        active_jobs = len(leases)
        try:
            update_worker_heartbeat(self.worker_id, active_jobs=active_jobs)
            renewed = extend_worker_job_leases(
                self.worker_id,
                leases,
                lease_s=self.lease_s,
            )
        except Exception:
            self._set_healthy(False)
            logger.exception("heartbeat_tick_failed", worker_id=self.worker_id)
            connections.close_all()
            return set()

        for job_id, attempt in leases:
            if job_id not in renewed:
                self.tracker.mark_lease_lost(job_id, attempt)

        self._set_healthy(True)
        return renewed

    def _run_loop(self) -> None:
        try:
            while not self._stop_event.wait(timeout=self.interval_s):
                self.beat_once()
        finally:
            connections.close_all()

    def start(self) -> None:
        """Start the background heartbeat daemon thread."""
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run_loop,
            name=f"forge-hb-{self.worker_id}",
            daemon=True,
        )
        self._thread.start()

    def stop(self, *, timeout_s: float = 5.0) -> None:
        """Signal the heartbeat loop to stop and wait briefly for thread exit."""
        self._stop_event.set()
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=timeout_s)
        self._thread = None


class LeaseReaperService:
    """Periodic expired-lease reaper loop (15s default interval)."""

    def __init__(
        self,
        *,
        interval_s: float = DEFAULT_REAPER_INTERVAL_SECONDS,
        batch_limit: int = 100,
    ) -> None:
        if interval_s <= 0:
            raise ValueError("interval_s must be positive.")
        if isinstance(batch_limit, bool) or not isinstance(batch_limit, int) or batch_limit < 1:
            raise ValueError("batch_limit must be an integer >= 1.")

        self.interval_s = float(interval_s)
        self.batch_limit = batch_limit
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    def run_once(self) -> ReapResult:
        """Run a single lease-reaping pass against PostgreSQL."""
        return reap_expired_leases(limit=self.batch_limit)

    def _run_loop(self) -> None:
        try:
            while not self._stop_event.wait(timeout=self.interval_s):
                try:
                    result = self.run_once()
                    if result.total_reaped > 0:
                        logger.warning(
                            "leases_reaped",
                            requeued_count=len(result.requeued_ids),
                            dead_count=len(result.dead_ids),
                        )
                except Exception:
                    logger.exception("lease_reaper_tick_failed")
                    connections.close_all()
        finally:
            connections.close_all()

    def start(self) -> None:
        """Start the background lease-reaper daemon thread."""
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run_loop,
            name="forge-lease-reaper",
            daemon=True,
        )
        self._thread.start()

    def stop(self, *, timeout_s: float = 5.0) -> None:
        """Signal the reaper loop to stop and wait briefly for thread exit."""
        self._stop_event.set()
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=timeout_s)
        self._thread = None
