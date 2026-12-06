"""JWT authentication middleware for TaskForge Channels WebSocket connections."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any
from urllib.parse import parse_qs

from asgiref.sync import sync_to_async
from django.contrib.auth.models import AbstractBaseUser, AnonymousUser
from django.db import connections
from rest_framework_simplejwt.authentication import JWTAuthentication
from rest_framework_simplejwt.exceptions import InvalidToken, TokenError

_WS_JWT_SUBPROTOCOL_PREFIX = "taskforge-jwt."


def _extract_ws_jwt(scope: dict[str, Any]) -> tuple[str | None, str | None]:
    """Extract JWT from Authorization header, Sec-WebSocket-Protocol, or fallback query param.

    Returns ``(token, accepted_subprotocol)``.
    """
    for raw_name, raw_value in scope.get("headers", ()):
        if bytes(raw_name).lower() == b"authorization":
            header_val = bytes(raw_value).decode("utf-8", errors="ignore").strip()
            parts = header_val.split(None, 1)
            if len(parts) == 2 and parts[0].lower() == "bearer" and parts[1].strip():
                return parts[1].strip(), None

    for subprotocol in scope.get("subprotocols", ()) or ():
        if isinstance(subprotocol, str) and subprotocol.startswith(_WS_JWT_SUBPROTOCOL_PREFIX):
            candidate = subprotocol[len(_WS_JWT_SUBPROTOCOL_PREFIX) :].strip()
            if candidate:
                return candidate, subprotocol

    query_bytes: bytes = scope.get("query_string", b"")
    if query_bytes:
        params = parse_qs(query_bytes.decode("utf-8", errors="ignore"))
        tokens = params.get("token")
        if tokens and tokens[0].strip():
            return tokens[0].strip(), None

    return None, None


def _authenticate_jwt_sync(raw_token: str) -> AbstractBaseUser | AnonymousUser:
    if not raw_token or raw_token.startswith("tf_live_"):
        return AnonymousUser()

    auth = JWTAuthentication()
    try:
        validated = auth.get_validated_token(raw_token.encode("utf-8"))
        user = auth.get_user(validated)
        if not getattr(user, "is_active", False):
            return AnonymousUser()
        return user
    except (InvalidToken, TokenError, Exception):
        return AnonymousUser()
    finally:
        connections.close_all()


class JWTWebSocketAuthMiddleware:
    """ASGI middleware validating SimpleJWT access tokens for WebSocket handshakes."""

    def __init__(
        self,
        inner: Callable[
            [
                dict[str, Any],
                Callable[[], Awaitable[dict[str, Any]]],
                Callable[[dict[str, Any]], Awaitable[None]],
            ],
            Awaitable[None],
        ],
    ) -> None:
        self.inner = inner

    async def __call__(
        self,
        scope: dict[str, Any],
        receive: Callable[[], Awaitable[dict[str, Any]]],
        send: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> None:
        raw_token, accepted_subprotocol = _extract_ws_jwt(scope)
        if raw_token:
            user = await sync_to_async(_authenticate_jwt_sync)(raw_token)
        else:
            user = AnonymousUser()
        enriched_scope = dict(scope)
        enriched_scope["user"] = user
        if accepted_subprotocol:
            enriched_scope["ws_accepted_subprotocol"] = accepted_subprotocol
        await self.inner(enriched_scope, receive, send)
