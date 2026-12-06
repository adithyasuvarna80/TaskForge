"""Production Django settings for TaskForge.

Enforces strict secret validation, PostgreSQL connectivity, WhiteNoise static
file serving, CORS allowlisting, TLS proxy headers, and JSON logging.
"""

from __future__ import annotations

import os

from django.core.exceptions import ImproperlyConfigured

from config.settings.base import *  # noqa: F403
from config.settings.base import MIDDLEWARE as _BASE_MIDDLEWARE
from config.settings.base import get_env_list

DEBUG = False

MIDDLEWARE = [
    _BASE_MIDDLEWARE[0],
    "whitenoise.middleware.WhiteNoiseMiddleware",
    *_BASE_MIDDLEWARE[1:],
]

_INSECURE_SECRET_MARKERS = ("local-dev", "insecure", "replace-with", "changeme", "dev-only")
SECRET_KEY = os.environ.get("DJANGO_SECRET_KEY", "").strip()
if (
    not SECRET_KEY
    or len(SECRET_KEY) < 32
    or any(marker in SECRET_KEY.lower() for marker in _INSECURE_SECRET_MARKERS)
):
    raise ImproperlyConfigured(
        "DJANGO_SECRET_KEY must be a secure random value (>= 32 chars) in production."
    )

ALLOWED_HOSTS = get_env_list("ALLOWED_HOSTS")
if not ALLOWED_HOSTS:
    raise ImproperlyConfigured("ALLOWED_HOSTS must be explicitly configured in production.")

CORS_ALLOWED_ORIGINS = get_env_list("CORS_ALLOWED_ORIGINS")
CSRF_TRUSTED_ORIGINS = get_env_list(
    "CSRF_TRUSTED_ORIGINS",
    [origin for origin in CORS_ALLOWED_ORIGINS if origin.startswith("https://")],
)

# Static files (collected during image build and served via WhiteNoise)
STORAGES = {
    "default": {
        "BACKEND": "django.core.files.storage.FileSystemStorage",
    },
    "staticfiles": {
        "BACKEND": "whitenoise.storage.CompressedManifestStaticFilesStorage",
    },
}

# Reverse-proxy HTTPS & transport security headers
SECURE_PROXY_SSL_HEADER = ("HTTP_X_FORWARDED_PROTO", "https")
USE_X_FORWARDED_HOST = True
SECURE_SSL_REDIRECT = os.environ.get("SECURE_SSL_REDIRECT", "true").lower() == "true"
SECURE_HSTS_SECONDS = int(os.environ.get("SECURE_HSTS_SECONDS", "31536000"))
SECURE_HSTS_INCLUDE_SUBDOMAINS = True
SECURE_HSTS_PRELOAD = True
SESSION_COOKIE_SECURE = True
CSRF_COOKIE_SECURE = True
SECURE_CONTENT_TYPE_NOSNIFF = True
SECURE_REFERRER_POLICY = "same-origin"
X_FRAME_OPTIONS = "DENY"
