"""Integration tests for API keys, JWT auth, demo permissions, and throttling (Prompt 2.4)."""

from __future__ import annotations

import hashlib
import logging

import pytest
from django.contrib.auth import get_user_model
from django.contrib.auth.models import Group
from django.core.cache import cache
from rest_framework.test import APIClient
from rest_framework.throttling import UserRateThrottle

from api.auth import generate_api_key
from api.models import APIKey
from api.permissions import DEMO_READONLY_GROUP


@pytest.fixture(autouse=True)
def _clear_throttle_cache() -> None:
    cache.clear()


@pytest.mark.django_db
def test_api_key_generation_hashing_last_used_and_revocation() -> None:
    """API keys use tf_live_ prefix, SHA-256 storage, last_used_at, and revocation."""
    User = get_user_model()
    owner = User.objects.create_user(username="owner", password="owner-password-123")

    api_key, raw_key = generate_api_key(name="billing-worker", created_by=owner)

    assert raw_key.startswith("tf_live_")
    assert api_key.prefix == raw_key[:16]
    assert api_key.key_hash == hashlib.sha256(raw_key.encode("utf-8")).hexdigest()
    assert api_key.key_hash != raw_key
    assert api_key.last_used_at is None

    client = APIClient()
    client.credentials(HTTP_AUTHORIZATION=f"Bearer {raw_key}")
    ok_resp = client.get("/api/v1/queues")
    assert ok_resp.status_code == 200

    api_key.refresh_from_db()
    assert api_key.last_used_at is not None

    # Revoked key is rejected
    api_key.revoke()
    revoked_resp = client.get("/api/v1/queues")
    assert revoked_resp.status_code == 401

    # X-API-Key header works for active keys and rejects invalid ones
    _, raw_key_2 = generate_api_key(name="x-header-key", created_by=owner)
    client.credentials(HTTP_X_API_KEY=raw_key_2)
    assert client.get("/api/v1/queues").status_code == 200

    client.credentials(HTTP_X_API_KEY="tf_live_invalid_token_value")
    assert client.get("/api/v1/queues").status_code == 401


@pytest.mark.django_db
def test_orphaned_api_key_with_deleted_owner_is_rejected() -> None:
    """Keys whose created_by user was deleted (created_by=NULL) must be rejected."""
    User = get_user_model()
    temp_user = User.objects.create_user(username="ephemeral", password="temp-password-123")
    api_key, raw_key = generate_api_key(name="orphan-key", created_by=temp_user)

    temp_user.delete()
    api_key.refresh_from_db()
    assert api_key.created_by is None

    client = APIClient()
    client.credentials(HTTP_AUTHORIZATION=f"Bearer {raw_key}")
    resp = client.get("/api/v1/queues")
    assert resp.status_code == 401


@pytest.mark.django_db
def test_jwt_login_refresh_and_bearer_distinction() -> None:
    """JWT Bearer tokens are not rejected by APIKeyAuthentication and allow refresh."""
    User = get_user_model()
    User.objects.create_user(username="admin_user", password="strong-password-123")

    client = APIClient()
    login_resp = client.post(
        "/api/v1/auth/login",
        {"username": "admin_user", "password": "strong-password-123"},
        format="json",
    )
    assert login_resp.status_code == 200
    tokens = login_resp.json()
    assert "access" in tokens
    assert "refresh" in tokens
    assert tokens["user"]["username"] == "admin_user"
    assert tokens["user"]["is_demo"] is False

    # Access protected endpoint using JWT Bearer token
    client.credentials(HTTP_AUTHORIZATION=f"Bearer {tokens['access']}")
    queues_resp = client.get("/api/v1/queues")
    assert queues_resp.status_code == 200

    # Refresh token issues a new access token
    refresh_resp = client.post(
        "/api/v1/auth/refresh",
        {"refresh": tokens["refresh"]},
        format="json",
    )
    assert refresh_resp.status_code == 200
    assert "access" in refresh_resp.json()


@pytest.mark.django_db
def test_api_key_endpoints_hide_hashes_and_show_raw_key_once(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """API key endpoints show raw key only on creation and never expose key_hash or secrets."""
    User = get_user_model()
    User.objects.create_user(username="key_manager", password="strong-password-123")
    client = APIClient()
    login = client.post(
        "/api/v1/auth/login",
        {"username": "key_manager", "password": "strong-password-123"},
        format="json",
    ).json()
    client.credentials(HTTP_AUTHORIZATION=f"Bearer {login['access']}")

    with caplog.at_level(logging.DEBUG):
        create_resp = client.post("/api/v1/api-keys", {"name": "ci-pipeline"}, format="json")

    assert create_resp.status_code == 201
    created = create_resp.json()
    raw_key = created["key"]
    assert raw_key.startswith("tf_live_")
    assert "key_hash" not in created
    assert raw_key not in caplog.text

    list_resp = client.get("/api/v1/api-keys")
    assert list_resp.status_code == 200
    listed = list_resp.json()["results"]
    assert len(listed) == 1
    assert "key" not in listed[0]
    assert "key_hash" not in listed[0]
    assert listed[0]["prefix"] == raw_key[:16]

    revoke_resp = client.post(f"/api/v1/api-keys/{created['id']}/revoke", format="json")
    assert revoke_resp.status_code == 200
    assert revoke_resp.json()["revoked_at"] is not None

    # Revoked key no longer authenticates
    key_client = APIClient()
    key_client.credentials(HTTP_AUTHORIZATION=f"Bearer {raw_key}")
    assert key_client.get("/api/v1/jobs").status_code == 401


@pytest.mark.django_db
def test_demo_user_is_read_only_across_mutating_endpoints() -> None:
    """Demo users can read resources but receive 403 on all mutating endpoints."""
    User = get_user_model()
    owner = User.objects.create_user(username="owner2", password="owner-password-123")
    existing_key, _ = generate_api_key(name="existing", created_by=owner)

    demo_user = User.objects.create_user(username="demo", password="demo-password-123")
    demo_group, _ = Group.objects.get_or_create(name=DEMO_READONLY_GROUP)
    demo_user.groups.add(demo_group)

    client = APIClient()
    login_resp = client.post(
        "/api/v1/auth/login",
        {"username": "demo", "password": "demo-password-123"},
        format="json",
    )
    assert login_resp.status_code == 200
    assert login_resp.json()["user"]["is_demo"] is True

    client.credentials(HTTP_AUTHORIZATION=f"Bearer {login_resp.json()['access']}")

    # Read endpoints allowed
    assert client.get("/api/v1/jobs").status_code == 200
    assert client.get("/api/v1/queues").status_code == 200
    assert client.get("/api/v1/api-keys").status_code == 200

    # All mutating endpoints forbidden (403)
    assert client.post("/api/v1/jobs", {"task": "send_email"}, format="json").status_code == 403
    assert (
        client.post(
            "/api/v1/jobs/bulk",
            {"jobs": [{"task": "send_email"}]},
            format="json",
        ).status_code
        == 403
    )
    assert client.post("/api/v1/api-keys", {"name": "demo-key"}, format="json").status_code == 403
    revoke_resp = client.post(f"/api/v1/api-keys/{existing_key.id}/revoke", format="json")
    assert revoke_resp.status_code == 403
    assert APIKey.objects.get(pk=existing_key.id).revoked_at is None


@pytest.mark.django_db
def test_rate_limiting_returns_429(monkeypatch: pytest.MonkeyPatch) -> None:
    """DRF throttling enforces rate limits and returns consistent 429 error payload."""
    monkeypatch.setitem(UserRateThrottle.THROTTLE_RATES, "user", "2/min")

    User = get_user_model()
    user = User.objects.create_user(username="throttled", password="strong-password-123")
    _, raw_key = generate_api_key(name="throttle-key", created_by=user)

    client = APIClient()
    client.credentials(HTTP_AUTHORIZATION=f"Bearer {raw_key}")

    assert client.get("/api/v1/queues").status_code == 200
    assert client.get("/api/v1/queues").status_code == 200
    third = client.get("/api/v1/queues")
    assert third.status_code == 429
    assert third.json()["error"]["code"] == "throttled"
