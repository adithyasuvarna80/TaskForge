"""Event bus and execution-mode wakeup notifications (embedded Event / distributed NOTIFY).

PostgreSQL remains the authoritative source of truth. Events are best-effort
notifications containing non-sensitive operational metadata—failures or missing
listeners never compromise job durability.
"""

from __future__ import annotations

import json
import os
import threading
from collections.abc import Callable
from datetime import UTC, datetime
from functools import partial
from typing import Any, Literal
from uuid import UUID

import psycopg
import structlog
from django.db import connection, connections, transaction

logger = structlog.get_logger("forge.events")

FORGE_NOTIFY_CHANNEL = "taskforge_jobs"
FORGE_EVENTS_CHANNEL = "taskforge_events"
VALID_FORGE_MODES = frozenset({"embedded", "distributed"})

_ALLOWED_EVENT_KEYS = frozenset(
    {
        "type",
        "timestamp",
        "job_id",
        "worker_id",
        "queue",
        "task",
        "state",
        "attempt",
        "status",
        "active_jobs",
        "reason",
        "error",
        "run_at",
        "queued",
        "running",
        "succeeded",
        "failed",
        "workers_alive",
    }
)

_EMBEDDED_WAKEUP_EVENT = threading.Event()
_SUBSCRIBERS_LOCK = threading.Lock()
_SUBSCRIBERS: list[Callable[[dict[str, Any]], None]] = []


def get_forge_mode() -> Literal["embedded", "distributed"]:
    """Return validated active execution mode ('embedded' or 'distributed')."""
    raw = os.environ.get("FORGE_MODE", "distributed").strip().lower()
    if raw == "embedded":
        return "embedded"
    if raw == "distributed":
        return "distributed"
    raise ValueError(f"Invalid FORGE_MODE {raw!r}; expected 'embedded' or 'distributed'.")


def get_embedded_wakeup_event() -> threading.Event:
    """Return the process-local wakeup Event used in FORGE_MODE=embedded."""
    return _EMBEDDED_WAKEUP_EVENT


def build_postgres_conninfo() -> str:
    """Resolve a direct PostgreSQL DSN for LISTEN/NOTIFY and advisory-lock connections."""
    settings_dict = connections["default"].settings_dict
    db_name = str(settings_dict.get("NAME") or "").strip()
    direct_url = os.environ.get("DIRECT_DATABASE_URL", "").strip()
    # In pytest-django, NAME is the ephemeral test database (e.g. 'test_taskforge');
    # never divert test connections to the production DIRECT_DATABASE_URL.
    if direct_url and not db_name.startswith("test_"):
        return direct_url

    host = str(settings_dict.get("HOST") or "127.0.0.1")
    port = str(settings_dict.get("PORT") or "5432")
    user = str(settings_dict.get("USER") or "")
    password = str(settings_dict.get("PASSWORD") or "")
    return psycopg.conninfo.make_conninfo(
        dbname=db_name,
        user=user,
        password=password,
        host=host,
        port=port,
    )


def subscribe_events(callback: Callable[[dict[str, Any]], None]) -> Callable[[], None]:
    """Register an in-process event listener callback and return an unsubscribe callable."""
    with _SUBSCRIBERS_LOCK:
        if callback not in _SUBSCRIBERS:
            _SUBSCRIBERS.append(callback)
    return lambda: unsubscribe_events(callback)


def unsubscribe_events(callback: Callable[[dict[str, Any]], None]) -> None:
    """Remove an in-process event listener callback if registered."""
    with _SUBSCRIBERS_LOCK:
        while callback in _SUBSCRIBERS:
            _SUBSCRIBERS.remove(callback)


def _sanitize_event(event_type: str, data: dict[str, Any]) -> dict[str, Any]:
    event: dict[str, Any] = {
        "type": event_type,
        "timestamp": datetime.now(tz=UTC).isoformat(),
    }
    for key, value in data.items():
        if key not in _ALLOWED_EVENT_KEYS or value is None:
            continue
        if key == "error":
            event[key] = str(value)[:240]
        elif isinstance(value, UUID):
            event[key] = str(value)
        elif isinstance(value, datetime):
            event[key] = value.astimezone(UTC).isoformat()
        else:
            event[key] = value
    return event


def _dispatch_in_process(event: dict[str, Any]) -> None:
    with _SUBSCRIBERS_LOCK:
        callbacks = list(_SUBSCRIBERS)
    for callback in callbacks:
        try:
            callback(dict(event))
        except Exception as exc:
            logger.warning(
                "in_process_event_subscriber_failed",
                event_type=event.get("type"),
                error=str(exc),
            )


def publish_event(event_type: str, data: dict[str, Any]) -> None:
    """Publish a sanitized operational event without ever compromising DB durability."""
    try:
        event = _sanitize_event(event_type, data)
        mode = get_forge_mode()
        if mode == "embedded":
            if connection.in_atomic_block:
                transaction.on_commit(partial(_dispatch_in_process, event))
            else:
                _dispatch_in_process(event)
            return

        payload = json.dumps(event, separators=(",", ":"))
        with connection.cursor() as cursor:
            cursor.execute("SELECT pg_notify(%s, %s);", (FORGE_EVENTS_CHANNEL, payload))
    except Exception as exc:
        logger.warning("event_publish_failed", event_type=event_type, error=str(exc))


def notify_job_available(job_id: UUID, queue: str, run_at: datetime) -> None:
    """Signal waiting workers that a job is queued/ready without exposing payloads."""
    try:
        mode = get_forge_mode()
        if mode == "embedded":
            if connection.in_atomic_block:
                transaction.on_commit(_EMBEDDED_WAKEUP_EVENT.set)
            else:
                _EMBEDDED_WAKEUP_EVENT.set()
            return

        event_payload = json.dumps(
            {
                "event": "job_available",
                "job_id": str(job_id),
                "queue": queue,
                "run_at": run_at.astimezone(UTC).isoformat(),
            }
        )
        with connection.cursor() as cursor:
            cursor.execute("SELECT pg_notify(%s, %s);", (FORGE_NOTIFY_CHANNEL, event_payload))
    except Exception as exc:
        logger.warning("worker_wakeup_notify_failed", job_id=str(job_id), error=str(exc))


class PostgresJobListener:
    """Dedicated non-pooled PostgreSQL LISTEN loop waking distributed workers."""

    def __init__(
        self,
        *,
        channel: str = FORGE_NOTIFY_CHANNEL,
        conninfo: str | None = None,
        notify_timeout_s: float = 0.5,
    ) -> None:
        if notify_timeout_s <= 0:
            raise ValueError("notify_timeout_s must be positive.")
        self.channel = channel
        self._conninfo = conninfo
        self._notify_timeout_s = float(notify_timeout_s)
        self.wakeup_event = threading.Event()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._conn_lock = threading.Lock()
        self._conn: psycopg.Connection[Any] | None = None

    def _close_conn(self) -> None:
        with self._conn_lock:
            conn = self._conn
            self._conn = None
        if conn is not None:
            try:
                conn.close()
            except Exception as exc:
                logger.debug("postgres_listener_close_ignored", error=str(exc))

    def _listen_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                dsn = self._conninfo or build_postgres_conninfo()
                conn = psycopg.connect(dsn, autocommit=True)
                with self._conn_lock:
                    self._conn = conn
                conn.execute(f"LISTEN {self.channel};")
                while not self._stop_event.is_set():
                    for _notify in conn.notifies(timeout=self._notify_timeout_s):
                        self.wakeup_event.set()
                        if self._stop_event.is_set():
                            break
            except Exception:
                if self._stop_event.is_set():
                    break
                logger.warning("postgres_listener_reconnecting", channel=self.channel)
                self._close_conn()
                self._stop_event.wait(timeout=1.0)
            finally:
                self._close_conn()

    def start(self) -> None:
        """Start the background LISTEN thread."""
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._listen_loop,
            name="forge-pg-listener",
            daemon=True,
        )
        self._thread.start()

    def stop(self, *, timeout_s: float = 5.0) -> None:
        """Stop listening and close the dedicated connection."""
        self._stop_event.set()
        self.wakeup_event.set()
        self._close_conn()
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=timeout_s)
        self._thread = None


class PostgresEventRelay:
    """Dedicated PostgreSQL LISTEN loop relaying ``taskforge_events`` payloads."""

    def __init__(
        self,
        *,
        on_event: Callable[[dict[str, Any]], None],
        channel: str = FORGE_EVENTS_CHANNEL,
        conninfo: str | None = None,
        notify_timeout_s: float = 0.5,
    ) -> None:
        if notify_timeout_s <= 0:
            raise ValueError("notify_timeout_s must be positive.")
        self._on_event = on_event
        self.channel = channel
        self._conninfo = conninfo
        self._notify_timeout_s = float(notify_timeout_s)
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._conn_lock = threading.Lock()
        self._conn: psycopg.Connection[Any] | None = None

    def _close_conn(self) -> None:
        with self._conn_lock:
            conn = self._conn
            self._conn = None
        if conn is not None:
            try:
                conn.close()
            except Exception as exc:
                logger.debug("postgres_event_relay_close_ignored", error=str(exc))

    def _listen_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                dsn = self._conninfo or build_postgres_conninfo()
                conn = psycopg.connect(dsn, autocommit=True)
                with self._conn_lock:
                    self._conn = conn
                conn.execute(f"LISTEN {self.channel};")
                while not self._stop_event.is_set():
                    for notify in conn.notifies(timeout=self._notify_timeout_s):
                        if self._stop_event.is_set():
                            break
                        try:
                            parsed = json.loads(notify.payload)
                            if isinstance(parsed, dict):
                                self._on_event(parsed)
                        except Exception as exc:
                            logger.warning("postgres_event_dispatch_failed", error=str(exc))
            except Exception:
                if self._stop_event.is_set():
                    break
                logger.warning("postgres_event_relay_reconnecting", channel=self.channel)
                self._close_conn()
                self._stop_event.wait(timeout=1.0)
            finally:
                self._close_conn()

    def start(self) -> None:
        """Start the background event relay thread."""
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._listen_loop,
            name="forge-pg-event-relay",
            daemon=True,
        )
        self._thread.start()

    def stop(self, *, timeout_s: float = 5.0) -> None:
        """Stop the event relay and close the dedicated connection."""
        self._stop_event.set()
        self._close_conn()
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=timeout_s)
        self._thread = None
