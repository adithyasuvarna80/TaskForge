"""Unit tests for TaskForge configuration and architectural boundaries."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest
from django.conf import settings
from django.core.exceptions import ImproperlyConfigured

from config.settings.base import build_postgres_database_config

BACKEND_DIR = Path(__file__).resolve().parents[2]


def test_timezone_is_utc() -> None:
    """All timestamps in Django must use UTC."""
    assert settings.TIME_ZONE == "UTC"
    assert settings.USE_TZ is True


def test_default_database_is_postgresql() -> None:
    """Configured default database must be PostgreSQL, never SQLite."""
    engine = settings.DATABASES["default"]["ENGINE"]
    assert engine == "django.db.backends.postgresql"


def test_missing_database_config_raises_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """Missing PostgreSQL configuration must raise ImproperlyConfigured rather than SQLite."""
    for key in (
        "DATABASE_URL",
        "POSTGRES_DB",
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
        "POSTGRES_HOST",
        "POSTGRES_PORT",
    ):
        monkeypatch.delenv(key, raising=False)

    with pytest.raises(ImproperlyConfigured, match="SQLite fallback is prohibited"):
        build_postgres_database_config()


def test_sqlite_database_url_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    """Explicit sqlite:// URLs must be rejected."""
    monkeypatch.setenv("DATABASE_URL", "sqlite:///db.sqlite3")

    with pytest.raises(ImproperlyConfigured, match="SQLite is prohibited"):
        build_postgres_database_config()


def test_forge_never_imports_api() -> None:
    """Architectural boundary check: forge must never import from api."""
    forge_dir = BACKEND_DIR / "forge"
    violations: list[str] = []

    for py_file in forge_dir.rglob("*.py"):
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == "api" or alias.name.startswith("api."):
                        violations.append(f"{py_file}: import {alias.name}")
            elif isinstance(node, ast.ImportFrom) and node.module:
                if node.module == "api" or node.module.startswith("api."):
                    violations.append(f"{py_file}: from {node.module} import ...")

    assert violations == []
