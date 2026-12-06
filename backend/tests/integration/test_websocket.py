"""Integration tests for /ws/events JWT authentication and real-time delivery."""

from __future__ import annotations

import asyncio
import json
from datetime import timedelta
from typing import Any

import pytest
from asgiref.testing import ApplicationCommunicator
from channels.layers import get_channel_layer
from django.contrib.auth import get_user_model
from django.contrib.auth.models import Group
from rest_framework_simplejwt.tokens import AccessToken, RefreshToken

from api.auth import generate_api_key
from api.permissions import DEMO_READONLY_GROUP
from api.ws_relay import broadcast_event_sync
from config.asgi import application


class _WsClient:
    """Minimal ASGI WebSocket test client wrapping ApplicationCommunicator."""

    def __init__(
        self,
        path: str,
        headers: list[tuple[bytes, bytes]] | None = None,
    ) -> None:
        raw_path, _, query = path.partition("?")
        scope: dict[str, Any] = {
            "type": "websocket",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "scheme": "ws",
            "path": raw_path,
            "raw_path": raw_path.encode("utf-8"),
            "query_string": query.encode("utf-8"),
            "headers": headers or [],
            "client": ("127.0.0.1", 50000),
            "server": ("127.0.0.1", 8000),
            "subprotocols": [],
        }
        self._comm = ApplicationCommunicator(application, scope)

    async def connect(self, timeout: float = 2.0) -> tuple[bool, int | None]:
        await self._comm.send_input({"type": "websocket.connect"})
        msg = await self._comm.receive_output(timeout=timeout)
        if msg["type"] == "websocket.accept":
            return True, None
        if msg["type"] == "websocket.close":
            return False, int(msg.get("code", 1000))
        raise AssertionError(f"Unexpected handshake response: {msg!r}")

    async def send_json(self, payload: dict[str, Any]) -> None:
        await self._comm.send_input({"type": "websocket.receive", "text": json.dumps(payload)})

    async def receive_json(self, timeout: float = 2.0) -> dict[str, Any]:
        msg = await self._comm.receive_output(timeout=timeout)
        assert msg["type"] == "websocket.send", f"Expected send, got {msg!r}"
        parsed = json.loads(msg["text"])
        assert isinstance(parsed, dict)
        return parsed

    async def disconnect(self, code: int = 1000) -> None:
        await self._comm.send_input({"type": "websocket.disconnect", "code": code})
        await self._comm.wait(timeout=2.0)


@pytest.mark.django_db(transaction=True)
def test_websocket_rejects_invalid_expired_refresh_and_api_key_tokens() -> None:
    """Unauthenticated, malformed, expired, refresh, and API-key tokens are rejected."""
    user_model = get_user_model()
    user = user_model.objects.create_user(username="ws_bad_user", password="strong-password-123")
    _, raw_api_key = generate_api_key(name="ws-denied-key", created_by=user)

    expired_token = AccessToken.for_user(user)
    expired_token.set_exp(lifetime=timedelta(seconds=-10))
    refresh_token = RefreshToken.for_user(user)

    async def _check_rejections() -> None:
        for path, headers in (
            ("/ws/events", []),
            ("/ws/events?token=not-a-valid-jwt", []),
            (f"/ws/events?token={expired_token}", []),
            (f"/ws/events?token={refresh_token}", []),
            (f"/ws/events?token={raw_api_key}", []),
            ("/ws/events", [(b"authorization", f"Bearer {raw_api_key}".encode())]),
        ):
            client = _WsClient(path, headers=headers)
            connected, close_code = await client.connect()
            assert connected is False, f"Unexpectedly allowed WebSocket connect for {path}"
            assert close_code == 4401
            await client.disconnect()

    asyncio.run(_check_rejections())


@pytest.mark.django_db(transaction=True)
def test_websocket_authenticates_jwt_relays_events_and_reconnects() -> None:
    """Valid JWT (and demo_readonly) receives job, heartbeat, and stats events cleanly."""
    user_model = get_user_model()
    user = user_model.objects.create_user(username="ws_demo_user", password="strong-password-123")
    group, _ = Group.objects.get_or_create(name=DEMO_READONLY_GROUP)
    user.groups.add(group)
    access_token = str(AccessToken.for_user(user))

    async def _test_stream() -> None:
        channel_layer = get_channel_layer()
        assert channel_layer is not None

        # Connect via query token
        comm1 = _WsClient(f"/ws/events?token={access_token}")
        connected1, _ = await comm1.connect()
        assert connected1 is True

        # Relay job_updated, worker_heartbeat, and stats_update through group
        await channel_layer.group_send(
            "taskforge_events",
            {
                "type": "forge.event",
                "payload": {
                    "type": "job_updated",
                    "job_id": "01950000-0000-7000-8000-000000000001",
                    "state": "running",
                    "queue": "default",
                },
            },
        )
        msg1: dict[str, Any] = await comm1.receive_json(timeout=2.0)
        assert msg1["type"] == "job_updated"
        assert msg1["state"] == "running"
        assert "payload" not in msg1

        await channel_layer.group_send(
            "taskforge_events",
            {
                "type": "forge.event",
                "payload": {
                    "type": "worker_heartbeat",
                    "worker_id": "worker-ws-1",
                    "status": "active",
                    "active_jobs": 1,
                },
            },
        )
        msg2: dict[str, Any] = await comm1.receive_json(timeout=2.0)
        assert msg2["type"] == "worker_heartbeat"
        assert msg2["worker_id"] == "worker-ws-1"

        await channel_layer.group_send(
            "taskforge_events",
            {
                "type": "forge.event",
                "payload": {
                    "type": "stats_update",
                    "queued": 2,
                    "running": 1,
                    "workers_alive": 1,
                },
            },
        )
        msg3: dict[str, Any] = await comm1.receive_json(timeout=2.0)
        assert msg3["type"] == "stats_update"
        assert msg3["workers_alive"] == 1

        await comm1.disconnect()

        # Reconnect cleanly using Authorization Bearer header
        comm2 = _WsClient(
            "/ws/events",
            headers=[(b"authorization", f"Bearer {access_token}".encode())],
        )
        connected2, _ = await comm2.connect()
        assert connected2 is True

        await comm2.send_json({"type": "ping"})
        pong = await comm2.receive_json(timeout=2.0)
        assert pong["type"] == "pong"
        await comm2.disconnect()

    asyncio.run(_test_stream())

    # Sync bridge helper never raises even without active subscribers
    broadcast_event_sync({"type": "job_created", "job_id": "id-1", "queue": "default"})
