"""ASGI config for TaskForge using Django Channels and Uvicorn.

Routes HTTP via Django ASGI and WebSockets (``/ws/events``) via
``JWTWebSocketAuthMiddleware``. When ``FORGE_MODE=embedded``, ASGI lifespan
manages an in-process ``EmbeddedRuntime`` (single Uvicorn worker required);
in both modes, lifespan manages ``WebSocketEventBridge``.
"""

from __future__ import annotations

import os
from collections.abc import Awaitable, Callable
from typing import Any

from channels.routing import ProtocolTypeRouter, URLRouter
from django.core.asgi import get_asgi_application

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings.dev")

django_asgi_app = get_asgi_application()

from api.routing import websocket_urlpatterns  # noqa: E402
from api.ws_auth import JWTWebSocketAuthMiddleware  # noqa: E402

_router = ProtocolTypeRouter(
    {
        "http": django_asgi_app,
        "websocket": JWTWebSocketAuthMiddleware(URLRouter(websocket_urlpatterns)),
    }
)


async def application(
    scope: dict[str, Any],
    receive: Callable[[], Awaitable[dict[str, Any]]],
    send: Callable[[dict[str, Any]], Awaitable[None]],
) -> None:
    """ASGI entrypoint handling embedded/WebSocket lifespan alongside HTTP and WS."""
    if scope["type"] != "lifespan":
        await _router(scope, receive, send)
        return

    from api.ws_relay import WebSocketEventBridge
    from forge.embedded import EmbeddedRuntime
    from forge.events import get_forge_mode

    runtime: EmbeddedRuntime | None = None
    ws_bridge: WebSocketEventBridge | None = None
    while True:
        message = await receive()
        msg_type = message["type"]
        if msg_type == "lifespan.startup":
            try:
                ws_bridge = WebSocketEventBridge()
                ws_bridge.start()
                if get_forge_mode() == "embedded":
                    runtime = EmbeddedRuntime()
                    runtime.start()
                await send({"type": "lifespan.startup.complete"})
            except Exception as exc:
                await send({"type": "lifespan.startup.failed", "message": str(exc)})
                return
        elif msg_type == "lifespan.shutdown":
            try:
                if runtime is not None:
                    runtime.stop(wait=True)
                    runtime = None
                if ws_bridge is not None:
                    ws_bridge.stop()
                    ws_bridge = None
                await send({"type": "lifespan.shutdown.complete"})
            except Exception as exc:
                await send({"type": "lifespan.shutdown.failed", "message": str(exc)})
            return
