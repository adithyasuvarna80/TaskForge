"""WebSocket URL routing for TaskForge Channels."""

from __future__ import annotations

from typing import Any

from django.urls import path

from api.consumers import TaskForgeEventsConsumer

websocket_urlpatterns: list[Any] = [
    path("ws/events", TaskForgeEventsConsumer.as_asgi()),
]
