"""Django Channels WebSocket consumer for real-time TaskForge dashboard updates."""

from __future__ import annotations

from typing import Any

from channels.generic.websocket import AsyncJsonWebsocketConsumer

TASKFORGE_EVENTS_GROUP = "taskforge_events"
WS_UNAUTHORIZED_CLOSE_CODE = 4401


class TaskForgeEventsConsumer(AsyncJsonWebsocketConsumer):  # type: ignore[misc]
    """Streams redacted job, worker heartbeat, and stats events to JWT-authenticated clients."""

    async def connect(self) -> None:
        """Accept only authenticated active dashboard users; close unauthorized clients."""
        user = self.scope.get("user")
        if user is None or not getattr(user, "is_authenticated", False):
            await self.close(code=WS_UNAUTHORIZED_CLOSE_CODE)
            return

        if self.channel_layer is not None:
            await self.channel_layer.group_add(TASKFORGE_EVENTS_GROUP, self.channel_name)
        subprotocol = self.scope.get("ws_accepted_subprotocol")
        if isinstance(subprotocol, str) and subprotocol:
            await self.accept(subprotocol=subprotocol)
        else:
            await self.accept()

    async def disconnect(self, code: int) -> None:
        """Remove disconnected socket from the broadcast group cleanly."""
        if self.channel_layer is not None:
            await self.channel_layer.group_discard(TASKFORGE_EVENTS_GROUP, self.channel_name)

    async def receive_json(self, content: Any, **kwargs: Any) -> None:
        """Respond to lightweight client ping keepalives."""
        if isinstance(content, dict) and content.get("type") == "ping":
            await self.send_json({"type": "pong"})

    async def forge_event(self, event: dict[str, Any]) -> None:
        """Forward sanitized group event payload to the connected WebSocket client."""
        payload = event.get("payload")
        if isinstance(payload, dict):
            await self.send_json(payload)
