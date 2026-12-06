"""Base Django settings for TaskForge.

PostgreSQL 16 (via psycopg 3) is mandatory in every environment. SQLite is never used.
"""

from __future__ import annotations

import os
from datetime import timedelta
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

import structlog
from django.core.exceptions import ImproperlyConfigured

from forge.observability import configure_sentry

BASE_DIR = Path(__file__).resolve().parent.parent.parent


def get_env_list(name: str, default: list[str] | None = None) -> list[str]:
    """Parse a comma-separated environment variable into a stripped list."""
    raw = os.environ.get(name)
    if raw is None:
        return list(default) if default is not None else []
    return [item.strip() for item in raw.split(",") if item.strip()]


def build_postgres_database_config() -> dict[str, Any]:
    """Build Django's PostgreSQL DATABASES['default'] dict from environment variables.

    Raises ImproperlyConfigured if database configuration is missing or not PostgreSQL.
    """
    database_url = os.environ.get("DATABASE_URL", "").strip()
    ssl_require = os.environ.get("DB_SSL_REQUIRE", "false").strip().lower() == "true"
    if database_url:
        parsed = urlparse(database_url)
        if parsed.scheme not in {"postgres", "postgresql"}:
            raise ImproperlyConfigured(
                f"Unsupported database scheme '{parsed.scheme}'. "
                "TaskForge requires PostgreSQL; SQLite is prohibited."
            )
        db_name = parsed.path.lstrip("/")
        if not db_name or not parsed.hostname or not parsed.username:
            raise ImproperlyConfigured(
                "DATABASE_URL must include scheme, user, host, and database name."
            )
        query_params = parse_qs(parsed.query)
        options: dict[str, str] = {}
        if "sslmode" in query_params and query_params["sslmode"]:
            options["sslmode"] = query_params["sslmode"][0]
        elif ssl_require:
            options["sslmode"] = "require"
        config: dict[str, Any] = {
            "ENGINE": "django.db.backends.postgresql",
            "NAME": unquote(db_name),
            "USER": unquote(parsed.username),
            "PASSWORD": unquote(parsed.password or ""),
            "HOST": parsed.hostname,
            "PORT": str(parsed.port or 5432),
            "CONN_MAX_AGE": int(os.environ.get("DB_CONN_MAX_AGE", "60")),
            "CONN_HEALTH_CHECKS": True,
        }
        if options:
            config["OPTIONS"] = options
        return config

    required_vars = ("POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_HOST")
    missing = [var for var in required_vars if not os.environ.get(var, "").strip()]
    if missing:
        missing_str = ", ".join(missing)
        raise ImproperlyConfigured(
            f"Missing required PostgreSQL configuration ({missing_str}) and DATABASE_URL is unset. "
            "SQLite fallback is prohibited."
        )

    pg_config: dict[str, Any] = {
        "ENGINE": "django.db.backends.postgresql",
        "NAME": os.environ["POSTGRES_DB"].strip(),
        "USER": os.environ["POSTGRES_USER"].strip(),
        "PASSWORD": os.environ["POSTGRES_PASSWORD"],
        "HOST": os.environ["POSTGRES_HOST"].strip(),
        "PORT": os.environ.get("POSTGRES_PORT", "5432").strip(),
        "CONN_MAX_AGE": int(os.environ.get("DB_CONN_MAX_AGE", "60")),
        "CONN_HEALTH_CHECKS": True,
    }
    if ssl_require:
        pg_config["OPTIONS"] = {"sslmode": "require"}
    return pg_config


INSTALLED_APPS = [
    "django.contrib.admin",
    "django.contrib.auth",
    "django.contrib.contenttypes",
    "django.contrib.sessions",
    "django.contrib.messages",
    "django.contrib.staticfiles",
    "rest_framework",
    "corsheaders",
    "channels",
    "forge.apps.ForgeConfig",
    "api.apps.ApiConfig",
    "demo_tasks.apps.DemoTasksConfig",
]

MIDDLEWARE = [
    "django.middleware.security.SecurityMiddleware",
    "corsheaders.middleware.CorsMiddleware",
    "django.contrib.sessions.middleware.SessionMiddleware",
    "django.middleware.common.CommonMiddleware",
    "django.middleware.csrf.CsrfViewMiddleware",
    "django.contrib.auth.middleware.AuthenticationMiddleware",
    "django.contrib.messages.middleware.MessageMiddleware",
    "django.middleware.clickjacking.XFrameOptionsMiddleware",
]

ROOT_URLCONF = "config.urls"

TEMPLATES = [
    {
        "BACKEND": "django.template.backends.django.DjangoTemplates",
        "DIRS": [],
        "APP_DIRS": True,
        "OPTIONS": {
            "context_processors": [
                "django.template.context_processors.request",
                "django.contrib.auth.context_processors.auth",
                "django.contrib.messages.context_processors.messages",
            ],
        },
    },
]

WSGI_APPLICATION = "config.wsgi.application"
ASGI_APPLICATION = "config.asgi.application"

DATABASES = {
    "default": build_postgres_database_config(),
}

AUTH_PASSWORD_VALIDATORS = [
    {"NAME": "django.contrib.auth.password_validation.UserAttributeSimilarityValidator"},
    {"NAME": "django.contrib.auth.password_validation.MinimumLengthValidator"},
    {"NAME": "django.contrib.auth.password_validation.CommonPasswordValidator"},
    {"NAME": "django.contrib.auth.password_validation.NumericPasswordValidator"},
]

LANGUAGE_CODE = "en-us"
TIME_ZONE = "UTC"
USE_I18N = True
USE_TZ = True

STATIC_URL = "static/"
STATIC_ROOT = BASE_DIR / "staticfiles"

DEFAULT_AUTO_FIELD = "django.db.models.BigAutoField"

FORGE_MODE = os.environ.get("FORGE_MODE", "distributed").strip().lower()
TASKFORGE_ENABLE_DEMO = os.environ.get("TASKFORGE_ENABLE_DEMO", "false").lower() == "true"

DATA_UPLOAD_MAX_MEMORY_SIZE = int(os.environ.get("DATA_UPLOAD_MAX_MEMORY_SIZE", "1048576"))
X_FRAME_OPTIONS = "DENY"
CORS_ALLOWED_ORIGINS = get_env_list("CORS_ALLOWED_ORIGINS")

CHANNEL_LAYERS = {
    "default": {
        "BACKEND": "channels.layers.InMemoryChannelLayer",
    }
}

REST_FRAMEWORK = {
    "DEFAULT_RENDERER_CLASSES": [
        "rest_framework.renderers.JSONRenderer",
    ],
    "DEFAULT_AUTHENTICATION_CLASSES": [
        "api.auth.APIKeyAuthentication",
        "rest_framework_simplejwt.authentication.JWTAuthentication",
    ],
    "DEFAULT_PERMISSION_CLASSES": [
        "rest_framework.permissions.IsAuthenticated",
        "api.permissions.NotDemoReadOnly",
    ],
    "DEFAULT_THROTTLE_CLASSES": [
        "rest_framework.throttling.AnonRateThrottle",
        "rest_framework.throttling.UserRateThrottle",
        "rest_framework.throttling.ScopedRateThrottle",
    ],
    "DEFAULT_THROTTLE_RATES": {
        "anon": "30/min",
        "user": "300/min",
        "enqueue": "600/min",
        "auth_login": "20/min",
        "api_keys": "30/min",
        "demo_burst": "10/min",
    },
    "EXCEPTION_HANDLER": "api.exceptions.taskforge_exception_handler",
}

SIMPLE_JWT = {
    "ACCESS_TOKEN_LIFETIME": timedelta(minutes=15),
    "REFRESH_TOKEN_LIFETIME": timedelta(days=1),
    "AUTH_HEADER_TYPES": ("Bearer",),
}

_settings_module = os.environ.get("DJANGO_SETTINGS_MODULE", "config.settings.dev")
_default_log_json = "false" if _settings_module.endswith(".dev") else "true"
LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO").upper()
LOG_JSON = os.environ.get("LOG_JSON", _default_log_json).lower() == "true"

SHARED_PROCESSORS: list[Any] = [
    structlog.contextvars.merge_contextvars,
    structlog.stdlib.add_log_level,
    structlog.stdlib.add_logger_name,
    structlog.processors.TimeStamper(fmt="iso", utc=True),
    structlog.processors.StackInfoRenderer(),
    structlog.processors.format_exc_info,
]

structlog.configure(
    processors=[
        *SHARED_PROCESSORS,
        structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
    ],
    logger_factory=structlog.stdlib.LoggerFactory(),
    cache_logger_on_first_use=True,
)

LOGGING = {
    "version": 1,
    "disable_existing_loggers": False,
    "formatters": {
        "structured": {
            "()": structlog.stdlib.ProcessorFormatter,
            "processor": (
                structlog.processors.JSONRenderer() if LOG_JSON else structlog.dev.ConsoleRenderer()
            ),
            "foreign_pre_chain": SHARED_PROCESSORS,
        },
    },
    "handlers": {
        "console": {
            "class": "logging.StreamHandler",
            "formatter": "structured",
        },
    },
    "root": {
        "handlers": ["console"],
        "level": LOG_LEVEL,
    },
    "loggers": {
        "django": {"handlers": ["console"], "level": LOG_LEVEL, "propagate": False},
        "uvicorn": {"handlers": ["console"], "level": LOG_LEVEL, "propagate": False},
        "forge": {"handlers": ["console"], "level": LOG_LEVEL, "propagate": False},
        "api": {"handlers": ["console"], "level": LOG_LEVEL, "propagate": False},
    },
}

configure_sentry()
