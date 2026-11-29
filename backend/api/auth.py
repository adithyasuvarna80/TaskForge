"""API key generation and DRF authentication for TaskForge."""

from __future__ import annotations

import hashlib
import secrets
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from rest_framework.authentication import BaseAuthentication
from rest_framework.exceptions import AuthenticationFailed
from rest_framework.request import Request

from api.models import APIKey

if TYPE_CHECKING:
    from django.contrib.auth.models import User

API_KEY_PREFIX = "tf_live_"


def hash_api_key(raw_key: str) -> str:
    """Return the SHA-256 hex digest of a raw API key."""
    return hashlib.sha256(raw_key.encode("utf-8")).hexdigest()


def generate_api_key(
    *,
    name: str,
    created_by: User,
) -> tuple[APIKey, str]:
    """Create a new APIKey storing only its SHA-256 hash, returning ``(obj, raw_key)``.

    The raw key is returned once and never stored or logged.
    """
    raw_key = f"{API_KEY_PREFIX}{secrets.token_urlsafe(32)}"
    prefix = raw_key[:16]
    key_obj = APIKey.objects.create(
        name=name,
        prefix=prefix,
        key_hash=hash_api_key(raw_key),
        created_by=created_by,
    )
    return key_obj, raw_key


class APIKeyAuthentication(BaseAuthentication):
    """Authenticate producer requests carrying ``tf_live_...`` API keys.

    Bearer tokens that do not start with ``tf_live_`` are ignored (returning
    ``None``) so SimpleJWT ``JWTAuthentication`` can validate dashboard JWTs.
    """

    keyword = "Bearer"

    def authenticate(self, request: Request) -> tuple[User, APIKey] | None:
        raw_key = self._extract_api_key(request)
        if raw_key is None:
            return None

        if not raw_key.startswith(API_KEY_PREFIX):
            raise AuthenticationFailed("Invalid API key format.")

        digest = hash_api_key(raw_key)
        try:
            api_key = APIKey.objects.select_related("created_by").get(key_hash=digest)
        except APIKey.DoesNotExist as exc:
            raise AuthenticationFailed("Invalid API key.") from exc

        if api_key.revoked_at is not None:
            raise AuthenticationFailed("API key has been revoked.")

        # Reject orphaned keys whose owner was deleted (created_by=NULL) or deactivated.
        if api_key.created_by is None or not api_key.created_by.is_active:
            raise AuthenticationFailed("API key owner is unavailable or inactive.")

        now = datetime.now(tz=UTC)
        APIKey.objects.filter(pk=api_key.pk).update(last_used_at=now)
        api_key.last_used_at = now
        return (api_key.created_by, api_key)

    def authenticate_header(self, request: Request) -> str:
        return self.keyword

    def _extract_api_key(self, request: Request) -> str | None:
        x_api_key = request.META.get("HTTP_X_API_KEY")
        if x_api_key is not None:
            stripped = str(x_api_key).strip()
            if not stripped:
                raise AuthenticationFailed("Empty X-API-Key header.")
            return stripped

        auth_header = str(request.META.get("HTTP_AUTHORIZATION", "")).strip()
        if not auth_header:
            return None

        parts = auth_header.split(None, 1)
        if len(parts) != 2 or parts[0].lower() != self.keyword.lower():
            return None

        token = parts[1].strip()
        if not token.startswith(API_KEY_PREFIX):
            # Allow JWT Bearer tokens to fall through to SimpleJWT.
            return None
        return token
