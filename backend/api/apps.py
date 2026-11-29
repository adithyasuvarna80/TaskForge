"""Django app configuration for api."""

from __future__ import annotations

from django.apps import AppConfig


class ApiConfig(AppConfig):
    """Configuration for the TaskForge control-plane API app."""

    default_auto_field = "django.db.models.BigAutoField"
    name = "api"
