"""Django app configuration for demo_tasks."""

from __future__ import annotations

from django.apps import AppConfig


class DemoTasksConfig(AppConfig):
    """Configuration for demonstration task handlers."""

    default_auto_field = "django.db.models.BigAutoField"
    name = "demo_tasks"

    def ready(self) -> None:
        """Register built-in demo tasks when Django initializes."""
        import demo_tasks.tasks  # noqa: F401
