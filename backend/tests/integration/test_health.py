"""Integration tests for /healthz and /readyz endpoints against real PostgreSQL."""

from __future__ import annotations

from unittest.mock import patch

import pytest
from django.db import DatabaseError
from django.test import Client
from pytest_django import DjangoAssertNumQueries


def test_healthz_succeeds_with_db_access_disabled(client: Client) -> None:
    """/healthz must return 200 OK even when pytest-django forbids DB access."""
    response = client.get("/healthz")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


@pytest.mark.django_db
def test_healthz_returns_ok_without_db_queries(
    client: Client,
    django_assert_num_queries: DjangoAssertNumQueries,
) -> None:
    """/healthz must return 200 OK without issuing any database queries."""
    with django_assert_num_queries(0):
        response = client.get("/healthz")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_healthz_succeeds_when_database_is_unavailable(client: Client) -> None:
    """/healthz must still return 200 OK even when PostgreSQL is unreachable."""
    with patch("django.db.connection.cursor", side_effect=DatabaseError("connection refused")):
        response = client.get("/healthz")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


@pytest.mark.django_db
def test_readyz_returns_ready_against_postgresql(client: Client) -> None:
    """/readyz must verify real PostgreSQL readiness and return 200 OK."""
    response = client.get("/readyz")

    assert response.status_code == 200
    assert response.json() == {"status": "ready", "database": "ok"}


def test_readyz_returns_503_when_database_is_unavailable(client: Client) -> None:
    """/readyz must return 503 Service Unavailable when PostgreSQL fails."""
    with patch("api.views.connection.cursor", side_effect=DatabaseError("connection refused")):
        response = client.get("/readyz")

    assert response.status_code == 503
    assert response.json() == {"status": "not_ready", "database": "unavailable"}
