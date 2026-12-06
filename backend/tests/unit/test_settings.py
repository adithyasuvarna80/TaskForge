"""Unit tests for TaskForge configuration and architectural boundaries."""

from __future__ import annotations

import ast
import importlib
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


def test_database_url_parses_sslmode_and_db_ssl_require(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Neon/production PostgreSQL TLS sslmode is preserved or applied cleanly."""
    monkeypatch.setenv(
        "DATABASE_URL",
        "postgresql://tf_user:strong_pass@ep-cool-pool.us-east-2.aws.neon.tech:5432/taskforge?sslmode=require",
    )
    cfg = build_postgres_database_config()
    assert cfg["ENGINE"] == "django.db.backends.postgresql"
    assert cfg["OPTIONS"]["sslmode"] == "require"


def test_prod_settings_rejects_dev_secret_and_missing_allowed_hosts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Production settings module rejects weak secrets or empty ALLOWED_HOSTS."""
    monkeypatch.setenv(
        "DATABASE_URL",
        "postgresql://tf_user:strong_pass@db.example.com:5432/taskforge",
    )
    monkeypatch.setenv("DJANGO_SECRET_KEY", "taskforge-local-dev-only-insecure-secret-key")
    monkeypatch.setenv("ALLOWED_HOSTS", "api.taskforge.example.com")

    with pytest.raises(ImproperlyConfigured, match="DJANGO_SECRET_KEY"):
        import config.settings.prod as prod_mod

        importlib.reload(prod_mod)

    monkeypatch.setenv("DJANGO_SECRET_KEY", "a" * 48)
    monkeypatch.delenv("ALLOWED_HOSTS", raising=False)
    with pytest.raises(ImproperlyConfigured, match="ALLOWED_HOSTS"):
        import config.settings.prod as prod_mod

        importlib.reload(prod_mod)


def test_prod_settings_loads_with_valid_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Production settings enforce DEBUG=False, WhiteNoise, HSTS, and CORS cleanly."""
    monkeypatch.setenv(
        "DATABASE_URL",
        "postgresql://tf_user:strong_pass@db.example.com:5432/taskforge?sslmode=require",
    )
    monkeypatch.setenv("DJANGO_SECRET_KEY", "x" * 48)
    monkeypatch.setenv("ALLOWED_HOSTS", "api.taskforge.example.com")
    monkeypatch.setenv("CORS_ALLOWED_ORIGINS", "https://dashboard.taskforge.pages.dev")

    import config.settings.prod as prod_mod

    importlib.reload(prod_mod)
    assert prod_mod.DEBUG is False
    assert "whitenoise.middleware.WhiteNoiseMiddleware" in prod_mod.MIDDLEWARE
    assert (
        prod_mod.STORAGES["staticfiles"]["BACKEND"]
        == "whitenoise.storage.CompressedManifestStaticFilesStorage"
    )
    assert prod_mod.SECURE_HSTS_SECONDS == 31536000
    assert prod_mod.SESSION_COOKIE_SECURE is True
    assert prod_mod.CSRF_COOKIE_SECURE is True
    assert prod_mod.CORS_ALLOWED_ORIGINS == ["https://dashboard.taskforge.pages.dev"]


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
            elif isinstance(node, ast.ImportFrom) and node.module is not None:
                if node.module == "api" or node.module.startswith("api."):
                    violations.append(f"{py_file}: from {node.module} import ...")

    assert violations == []
