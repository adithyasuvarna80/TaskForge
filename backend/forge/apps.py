"""Django app configuration for forge."""

from __future__ import annotations

from django.apps import AppConfig


class ForgeConfig(AppConfig):
    """Configuration for the isolated core queue engine app."""

    default_auto_field = "django.db.models.BigAutoField"
    name = "forge"

    def ready(self) -> None:
        """Register built-in TaskForge tasks when Django initializes."""
        from forge.http_task import register_builtin_tasks

        register_builtin_tasks()
