"""Development Django settings for TaskForge."""

from __future__ import annotations

import os

from config.settings.base import *  # noqa: F403
from config.settings.base import get_env_list

DEBUG = os.environ.get("DJANGO_DEBUG", "true").lower() == "true"
TASKFORGE_ENABLE_DEMO = os.environ.get("TASKFORGE_ENABLE_DEMO", "true").lower() == "true"

SECRET_KEY = os.environ.get(
    "DJANGO_SECRET_KEY",
    "taskforge-local-dev-only-insecure-secret-key",
)

ALLOWED_HOSTS = get_env_list("ALLOWED_HOSTS", ["localhost", "127.0.0.1", "0.0.0.0", "testserver"])  # noqa: S104
