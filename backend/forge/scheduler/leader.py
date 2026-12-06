"""PostgreSQL advisory-lock leader election and cron firing service."""

from __future__ import annotations

import threading
from datetime import UTC, datetime
from typing import Any

import psycopg
import structlog
from django.db import connections, transaction

from forge.enqueue import enqueue_with_status
from forge.events import build_postgres_conninfo
from forge.scheduler.cron import compute_next_run_at
from forge.sql import advance_schedule, claim_due_schedules

logger = structlog.get_logger("forge.scheduler.leader")

# Deterministic 64-bit signed integer advisory lock key for TaskForge cron leader.
DEFAULT_SCHEDULER_LOCK_ID = 0x5441534B_464F5247


class AdvisoryLockElector:
    """Session-level ``pg_try_advisory_lock`` holder on a dedicated direct DB connection.

    Note: Requires a direct (non-transaction-pooled) PostgreSQL connection because
    session advisory locks stay held only for the lifetime of that TCP session.
    """

    def __init__(
        self,
        *,
        lock_id: int = DEFAULT_SCHEDULER_LOCK_ID,
        conninfo: str | None = None,
    ) -> None:
        if isinstance(lock_id, bool) or not isinstance(lock_id, int):
            raise ValueError("lock_id must be an integer.")
        self.lock_id = lock_id
        self._conninfo = conninfo
        self._lock = threading.Lock()
        self._conn: psycopg.Connection[Any] | None = None
        self._is_leader = False

    @property
    def is_leader(self) -> bool:
        """Return whether this elector currently holds the advisory lock."""
        with self._lock:
            return self._is_leader

    def _close_conn_locked(self) -> None:
        conn = self._conn
        self._conn = None
        self._is_leader = False
        if conn is not None:
            try:
                conn.close()
            except Exception as exc:
                logger.debug("advisory_lock_close_ignored", error=str(exc))

    def _ensure_conn_locked(self) -> psycopg.Connection[Any]:
        if self._conn is not None and not self._conn.closed:
            return self._conn
        dsn = self._conninfo or build_postgres_conninfo()
        self._conn = psycopg.connect(dsn, autocommit=True)
        return self._conn

    def try_acquire_or_verify(self) -> bool:
        """Acquire the advisory lock, or verify the held dedicated session is alive."""
        with self._lock:
            try:
                conn = self._ensure_conn_locked()
                if self._is_leader:
                    row = conn.execute("SELECT 1;").fetchone()
                    if row and row[0] == 1:
                        return True
                    self._close_conn_locked()
                    conn = self._ensure_conn_locked()

                row = conn.execute(
                    "SELECT pg_try_advisory_lock(%s);",
                    (self.lock_id,),
                ).fetchone()
                acquired = bool(row and row[0])
                if acquired and not self._is_leader:
                    logger.info("scheduler_leadership_acquired", lock_id=self.lock_id)
                self._is_leader = acquired
                return acquired
            except Exception:
                logger.warning("scheduler_advisory_lock_check_failed", lock_id=self.lock_id)
                self._close_conn_locked()
                return False

    def release(self) -> None:
        """Unlock the advisory lock cleanly and close the dedicated connection."""
        with self._lock:
            conn = self._conn
            was_leader = self._is_leader
            if conn is not None and not conn.closed and was_leader:
                try:
                    conn.execute("SELECT pg_advisory_unlock(%s);", (self.lock_id,))
                    logger.info("scheduler_leadership_released", lock_id=self.lock_id)
                except Exception as exc:
                    logger.debug("advisory_unlock_ignored", lock_id=self.lock_id, error=str(exc))
            self._close_conn_locked()

    def simulate_connection_loss(self) -> None:
        """Close the dedicated lock connection abruptly to test leader failover."""
        with self._lock:
            self._close_conn_locked()


class SchedulerService:
    """Leader-elected cron scheduler that atomically enqueues due schedules."""

    def __init__(
        self,
        *,
        poll_interval_s: float = 1.0,
        batch_limit: int = 100,
        lock_id: int = DEFAULT_SCHEDULER_LOCK_ID,
        elector: AdvisoryLockElector | None = None,
    ) -> None:
        if poll_interval_s <= 0:
            raise ValueError("poll_interval_s must be positive.")
        if isinstance(batch_limit, bool) or not isinstance(batch_limit, int) or batch_limit < 1:
            raise ValueError("batch_limit must be an integer >= 1.")

        self.poll_interval_s = float(poll_interval_s)
        self.batch_limit = batch_limit
        self.elector = elector if elector is not None else AdvisoryLockElector(lock_id=lock_id)
        self._stop_event = threading.Event()
        self._run_started = False
        self._run_finished_event = threading.Event()

    @property
    def is_leader(self) -> bool:
        """Return True when this scheduler instance holds the PostgreSQL leader lock."""
        return self.elector.is_leader

    def run_once(self, *, now: datetime | None = None) -> int:
        """Fire all due schedules transactionally if and only if holding the leader lock."""
        if self._stop_event.is_set():
            return 0
        if not self.elector.try_acquire_or_verify():
            return 0

        reference_now = (now or datetime.now(tz=UTC)).astimezone(UTC)
        fired_count = 0

        with transaction.atomic():
            due_schedules = claim_due_schedules(now=reference_now, limit=self.batch_limit)
            for sched in due_schedules:
                tick_key = f"schedule:{sched.id}:{sched.next_run_at.astimezone(UTC).isoformat()}"
                enqueue_with_status(
                    sched.task,
                    sched.payload,
                    queue=sched.queue,
                    idempotency_key=tick_key,
                )
                next_run = compute_next_run_at(sched.cron_expression, after=reference_now)
                advance_schedule(
                    sched.id,
                    last_run_at=reference_now,
                    next_run_at=next_run,
                    expected_next_run_at=sched.next_run_at,
                )
                fired_count += 1

        if fired_count > 0:
            logger.info("scheduler_fired_due_schedules", count=fired_count)
        return fired_count

    def run(self) -> None:
        """Poll for leadership and fire due schedules until stopped."""
        self._run_started = True
        self._run_finished_event.clear()
        logger.info(
            "scheduler_started",
            lock_id=self.elector.lock_id,
            poll_interval_s=self.poll_interval_s,
        )
        try:
            while not self._stop_event.is_set():
                try:
                    self.run_once()
                except Exception:
                    logger.exception("scheduler_tick_failed")
                    connections.close_all()
                self._stop_event.wait(timeout=self.poll_interval_s)
        finally:
            self.elector.release()
            connections.close_all()
            logger.info("scheduler_stopped", lock_id=self.elector.lock_id)
            self._run_finished_event.set()

    def stop(self, *, wait: bool = True) -> None:
        """Stop polling, release leadership cleanly, and optionally wait for exit."""
        self._stop_event.set()
        if wait and self._run_started:
            self._run_finished_event.wait(timeout=10.0)
        else:
            self.elector.release()
