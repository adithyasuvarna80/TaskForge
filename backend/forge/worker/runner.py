"""Worker claim loop, capacity tracking, heartbeats, and graceful shutdown."""

from __future__ import annotations

import os
import socket
import threading
from collections.abc import Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import UTC, datetime
from uuid import UUID, uuid4

import structlog
from django.db import connections

from forge.observability import capture_unexpected_worker_exception
from forge.sql import (
    ClaimedJob,
    ack_job_timed_out,
    claim_jobs,
    next_pending_wake_at,
    register_worker,
)
from forge.worker.executor import ExecutionResult, execute_job_in_worker_thread
from forge.worker.heartbeat import (
    DEFAULT_HEARTBEAT_INTERVAL_SECONDS,
    DEFAULT_LEASE_SECONDS,
    DEFAULT_REAPER_INTERVAL_SECONDS,
    ActiveJobTracker,
    HeartbeatService,
    LeaseReaperService,
)
from forge.worker.shutdown import DEFAULT_SHUTDOWN_TIMEOUT_SECONDS, ShutdownCoordinator

logger = structlog.get_logger("forge.worker.runner")


def default_worker_id() -> str:
    """Generate a unique worker identifier from hostname, PID, and a short suffix."""
    return f"{socket.gethostname()}-{os.getpid()}-{uuid4().hex[:8]}"


class WorkerRunner:
    """Polls PostgreSQL for due jobs and executes them up to configured concurrency."""

    def __init__(
        self,
        *,
        queues: Sequence[str] = ("default",),
        concurrency: int = 4,
        worker_id: str | None = None,
        poll_interval_s: float = 0.5,
        lease_s: int = DEFAULT_LEASE_SECONDS,
        heartbeat_interval_s: float = DEFAULT_HEARTBEAT_INTERVAL_SECONDS,
        reaper_interval_s: float = DEFAULT_REAPER_INTERVAL_SECONDS,
        shutdown_timeout_s: float = DEFAULT_SHUTDOWN_TIMEOUT_SECONDS,
        enable_heartbeat: bool = True,
        enable_reaper: bool = True,
        wakeup_event: threading.Event | None = None,
        include_schedules_in_wakeup: bool = False,
    ) -> None:
        if isinstance(concurrency, bool) or not isinstance(concurrency, int) or concurrency < 1:
            raise ValueError("concurrency must be an integer >= 1.")
        if poll_interval_s <= 0:
            raise ValueError("poll_interval_s must be positive.")
        if isinstance(lease_s, bool) or not isinstance(lease_s, int) or lease_s < 1:
            raise ValueError("lease_s must be an integer >= 1.")
        if heartbeat_interval_s <= 0:
            raise ValueError("heartbeat_interval_s must be positive.")
        if reaper_interval_s <= 0:
            raise ValueError("reaper_interval_s must be positive.")
        if shutdown_timeout_s < 0:
            raise ValueError("shutdown_timeout_s must be non-negative.")

        normalized_queues = [q.strip() for q in queues if isinstance(q, str) and q.strip()]
        if not normalized_queues:
            raise ValueError("queues must contain at least one non-empty queue name.")

        self.queues = tuple(normalized_queues)
        self.concurrency = concurrency
        self.worker_id = (
            worker_id.strip() if worker_id and worker_id.strip() else default_worker_id()
        )
        self.poll_interval_s = float(poll_interval_s)
        self.lease_s = lease_s
        self.heartbeat_interval_s = float(heartbeat_interval_s)
        self.reaper_interval_s = float(reaper_interval_s)
        self.shutdown_timeout_s = float(shutdown_timeout_s)
        self.enable_heartbeat = enable_heartbeat
        self.enable_reaper = enable_reaper
        self._wakeup_event = wakeup_event
        self._include_schedules_in_wakeup = include_schedules_in_wakeup

        self._stop_event = threading.Event()
        self._run_started = False
        self._run_finished_event = threading.Event()
        self._tracker = ActiveJobTracker()
        self._timers_lock = threading.Lock()
        self._timeout_timers: dict[tuple[UUID, int], threading.Timer] = {}
        self._executor: ThreadPoolExecutor | None = None
        self._heartbeat_service: HeartbeatService | None = None
        self._reaper_service: LeaseReaperService | None = None
        self._shutdown_coordinator: ShutdownCoordinator | None = None

    @property
    def active_count(self) -> int:
        """Return the number of currently tracked in-flight job futures."""
        return self._tracker.running_count

    def _reap_completed_futures(self) -> int:
        """Collect completed futures, log unexpected errors, and return reaped count."""
        done = self._tracker.reap_completed_futures()
        for fut in done:
            exc = fut.exception()
            if exc is not None:
                capture_unexpected_worker_exception(
                    exc,
                    job_id="unknown",
                    task="unknown",
                    queue=",".join(self.queues),
                    attempt=0,
                    worker_id=self.worker_id,
                )
                logger.exception(
                    "worker_future_failed",
                    worker_id=self.worker_id,
                    exc_info=exc,
                )
        return len(done)

    def _available_slots(self) -> int:
        self._reap_completed_futures()
        return max(0, self.concurrency - self._tracker.running_count)

    def _handle_job_timeout(
        self,
        job_id: UUID,
        attempt: int,
        timeout_s: int,
        timed_out_flag: threading.Event,
    ) -> None:
        """Record a soft timeout in PostgreSQL and stop heartbeating the timed-out attempt."""
        timed_out_flag.set()
        if self._stop_event.is_set():
            return
        connections.close_all()
        try:
            new_state = ack_job_timed_out(
                job_id,
                attempt,
                error=f"Soft timeout exceeded after {timeout_s}s",
            )
            self._tracker.mark_lease_lost(job_id, attempt)
            logger.warning(
                "job_soft_timeout",
                worker_id=self.worker_id,
                job_id=str(job_id),
                attempt=attempt,
                timeout_s=timeout_s,
                new_state=new_state,
            )
            if new_state == "queued" and self._wakeup_event is not None:
                self._wakeup_event.set()
        except Exception:
            logger.exception(
                "job_soft_timeout_failed",
                worker_id=self.worker_id,
                job_id=str(job_id),
                attempt=attempt,
            )
        finally:
            connections.close_all()

    def _on_job_done(
        self,
        job_id: UUID,
        attempt: int,
        done_fut: Future[ExecutionResult],
        timer: threading.Timer,
    ) -> None:
        timer.cancel()
        with self._timers_lock:
            self._timeout_timers.pop((job_id, attempt), None)
        self._tracker.remove(job_id, done_fut, expected_attempt=attempt)
        if self._wakeup_event is not None:
            self._wakeup_event.set()

    def _submit_job(self, executor: ThreadPoolExecutor, job: ClaimedJob) -> None:
        timed_out_flag = threading.Event()
        cancel_event = threading.Event()
        fut: Future[ExecutionResult] = executor.submit(
            execute_job_in_worker_thread,
            job,
            cancel_event=cancel_event,
            timed_out_flag=timed_out_flag,
        )
        self._tracker.add(job.id, job.attempts, fut)
        timer = threading.Timer(
            float(job.timeout_s),
            self._handle_job_timeout,
            args=(job.id, job.attempts, job.timeout_s, timed_out_flag),
        )
        timer.daemon = True
        with self._timers_lock:
            self._timeout_timers[(job.id, job.attempts)] = timer
        timer.start()
        fut.add_done_callback(
            lambda done_fut: self._on_job_done(job.id, job.attempts, done_fut, timer)
        )

    def _compute_idle_wait_s(self) -> float:
        wait_s = self.poll_interval_s
        try:
            next_wake = next_pending_wake_at(
                include_schedules=self._include_schedules_in_wakeup,
            )
            if next_wake is not None:
                delta = max(0.01, (next_wake - datetime.now(tz=UTC)).total_seconds())
                wait_s = min(wait_s, delta)
        except Exception:
            logger.warning("next_wake_query_failed", worker_id=self.worker_id)
        return wait_s

    def _wait_for_wakeup_or_stop(self, wait_s: float) -> None:
        if self._wakeup_event is None:
            self._stop_event.wait(timeout=wait_s)
            return
        remaining = wait_s
        while remaining > 0 and not self._stop_event.is_set():
            chunk = min(remaining, 0.25)
            if self._wakeup_event.wait(timeout=chunk):
                return
            remaining -= chunk

    def run_once(self) -> int:
        """Claim and submit up to available capacity; return number of claimed jobs."""
        if self._stop_event.is_set() or self._executor is None:
            return 0

        if self._heartbeat_service is not None and not self._heartbeat_service.is_healthy:
            logger.warning("claiming_paused_unhealthy_heartbeat", worker_id=self.worker_id)
            return 0

        slots = self._available_slots()
        if slots <= 0:
            return 0

        claimed = claim_jobs(
            self.queues,
            worker_id=self.worker_id,
            limit=slots,
            lease_s=self.lease_s,
        )
        for job in claimed:
            self._submit_job(self._executor, job)
        return len(claimed)

    def run(self) -> None:
        """Register worker, start heartbeats/reaper, and run claim loop until stopped."""
        self._run_started = True
        self._run_finished_event.clear()

        register_worker(
            self.worker_id,
            hostname=socket.gethostname(),
            pid=os.getpid(),
            queues=self.queues,
            concurrency=self.concurrency,
        )

        if self.enable_heartbeat:
            self._heartbeat_service = HeartbeatService(
                worker_id=self.worker_id,
                tracker=self._tracker,
                interval_s=self.heartbeat_interval_s,
                lease_s=self.lease_s,
            )
            self._heartbeat_service.start()

        if self.enable_reaper:
            self._reaper_service = LeaseReaperService(interval_s=self.reaper_interval_s)
            self._reaper_service.start()

        self._shutdown_coordinator = ShutdownCoordinator(
            worker_id=self.worker_id,
            tracker=self._tracker,
            stop_claiming_event=self._stop_event,
            heartbeat_service=self._heartbeat_service,
            reaper_service=self._reaper_service,
            timeout_s=self.shutdown_timeout_s,
        )

        logger.info(
            "worker_started",
            worker_id=self.worker_id,
            queues=list(self.queues),
            concurrency=self.concurrency,
            lease_s=self.lease_s,
        )
        self._executor = ThreadPoolExecutor(
            max_workers=self.concurrency,
            thread_name_prefix=f"forge-{self.worker_id}",
        )
        try:
            while not self._stop_event.is_set():
                if self._wakeup_event is not None:
                    self._wakeup_event.clear()
                try:
                    claimed_count = self.run_once()
                except Exception as exc:
                    logger.warning(
                        "worker_claim_iteration_failed",
                        worker_id=self.worker_id,
                        error=str(exc),
                    )
                    connections.close_all()
                    self._stop_event.wait(timeout=self.poll_interval_s)
                    continue
                if self._stop_event.is_set():
                    break
                if claimed_count == 0 or self._available_slots() == 0:
                    self._wait_for_wakeup_or_stop(self._compute_idle_wait_s())
        finally:
            try:
                with self._timers_lock:
                    for active_timer in self._timeout_timers.values():
                        active_timer.cancel()
                    self._timeout_timers.clear()
                if self._shutdown_coordinator is not None:
                    self._shutdown_coordinator.shutdown()
                has_stuck_futures = any(not fut.done() for fut in self._tracker.snapshot_futures())
                self._shutdown_executor(wait=not has_stuck_futures)
                connections.close_all()
                logger.info("worker_stopped", worker_id=self.worker_id)
            finally:
                self._run_finished_event.set()

    def _shutdown_executor(self, *, wait: bool) -> None:
        executor = self._executor
        if executor is not None:
            executor.shutdown(wait=wait)
            self._reap_completed_futures()
            self._executor = None

    def stop(self, *, wait: bool = True) -> None:
        """Signal the claim loop to stop claiming new jobs and shut down cleanly."""
        self._stop_event.set()
        if wait and self._run_started:
            self._run_finished_event.wait(timeout=self.shutdown_timeout_s + 5.0)
