"""Bridge between forge.events (Event / NOTIFY) and Channels WebSocket groups."""

from __future__ import annotations

import threading
from typing import Any

import structlog
from asgiref.sync import async_to_sync
from channels.layers import get_channel_layer
from django.db import connections

from api.consumers import TASKFORGE_EVENTS_GROUP
from forge.events import (
    PostgresEventRelay,
    get_forge_mode,
    subscribe_events,
    unsubscribe_events,
)
from forge.sql import get_overview_stats

logger = structlog.get_logger("api.ws_relay")


def broadcast_event_sync(event: dict[str, Any]) -> None:
    """Push a sanitized event dictionary to all connected ``/ws/events`` WebSockets."""
    try:
        channel_layer = get_channel_layer()
        if channel_layer is None:
            return
        async_to_sync(channel_layer.group_send)(
            TASKFORGE_EVENTS_GROUP,
            {"type": "forge.event", "payload": event},
        )
    except Exception as exc:
        logger.debug("ws_broadcast_skipped", error=str(exc))


class WebSocketEventBridge:
    """Runs inside ASGI lifespan to relay engine events and periodic stats snapshots."""

    def __init__(self, *, stats_interval_s: float = 5.0) -> None:
        self.stats_interval_s = float(stats_interval_s)
        self._stop_event = threading.Event()
        self._pg_relay: PostgresEventRelay | None = None
        self._subscribed = False
        self._stats_thread: threading.Thread | None = None

    def _stats_loop(self) -> None:
        while not self._stop_event.wait(timeout=self.stats_interval_s):
            try:
                stats = get_overview_stats(window_s=3600)
                broadcast_event_sync({"type": "stats_update", **stats})
            except Exception as exc:
                logger.debug("ws_stats_broadcast_failed", error=str(exc))
                connections.close_all()

    def start(self) -> None:
        """Start event bus subscription (embedded or PostgreSQL LISTEN) and stats ticker."""
        self._stop_event.clear()
        if get_forge_mode() == "embedded":
            subscribe_events(broadcast_event_sync)
            self._subscribed = True
        else:
            self._pg_relay = PostgresEventRelay(on_event=broadcast_event_sync)
            self._pg_relay.start()

        self._stats_thread = threading.Thread(
            target=self._stats_loop,
            name="forge-ws-stats",
            daemon=True,
        )
        self._stats_thread.start()

    def stop(self) -> None:
        """Detach subscribers, close PostgreSQL relay, and stop stats ticker cleanly."""
        self._stop_event.set()
        if self._subscribed:
            unsubscribe_events(broadcast_event_sync)
            self._subscribed = False
        if self._pg_relay is not None:
            self._pg_relay.stop()
            self._pg_relay = None
        if self._stats_thread is not None and self._stats_thread.is_alive():
            self._stats_thread.join(timeout=5.0)
        self._stats_thread = None
