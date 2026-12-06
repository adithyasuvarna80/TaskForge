"""Observability helpers: structured logging helpers and opt-in Sentry integration."""

from __future__ import annotations

import os
import re
from typing import Any
from uuid import UUID

import sentry_sdk
from sentry_sdk.integrations.django import DjangoIntegration

from forge.registry import JobCancelledError, PermanentError

_SENSITIVE_KEY_RE = re.compile(
    r"(password|secret|token|api[-_]?key|authorization|cookie|private[-_]?key|key[-_]?hash|signature|credential)",
    re.IGNORECASE,
)

_EXPECTED_TASK_EXCEPTIONS = (PermanentError, JobCancelledError)


def scrub_sensitive_data(value: Any) -> Any:
    """Recursively mask sensitive keys so credentials and secrets never leave TaskForge."""
    if isinstance(value, dict):
        sanitized: dict[str, Any] = {}
        for key, item in value.items():
            if isinstance(key, str) and _SENSITIVE_KEY_RE.search(key):
                sanitized[key] = "[REDACTED]"
            else:
                sanitized[key] = scrub_sensitive_data(item)
        return sanitized
    if isinstance(value, list):
        return [scrub_sensitive_data(item) for item in value]
    if isinstance(value, tuple):
        return [scrub_sensitive_data(item) for item in value]
    return value


def _before_send(event: dict[str, Any], hint: dict[str, Any]) -> dict[str, Any] | None:
    """Drop expected domain errors and strip sensitive fields before transmission."""
    exc_info = hint.get("exc_info")
    if isinstance(exc_info, tuple) and len(exc_info) >= 2:
        exc_obj = exc_info[1]
        if isinstance(exc_obj, _EXPECTED_TASK_EXCEPTIONS):
            return None

    return dict(scrub_sensitive_data(event))


def configure_sentry(*, dsn_override: str | None = None) -> bool:
    """Initialize Sentry SDK when ``SENTRY_DSN`` is configured. Returns True if enabled."""
    dsn = (os.environ.get("SENTRY_DSN", "") if dsn_override is None else dsn_override).strip()
    if not dsn:
        return False

    raw_rate = os.environ.get("SENTRY_TRACES_SAMPLE_RATE", "0.0").strip()
    try:
        traces_sample_rate = max(0.0, min(1.0, float(raw_rate)))
    except ValueError:
        traces_sample_rate = 0.0

    environment = os.environ.get("SENTRY_ENVIRONMENT", "development").strip() or "development"
    release = os.environ.get("SENTRY_RELEASE", "").strip() or None

    sentry_sdk.init(
        dsn=dsn,
        integrations=[DjangoIntegration()],
        traces_sample_rate=traces_sample_rate,
        environment=environment,
        release=release,
        send_default_pii=False,
        before_send=_before_send,  # type: ignore[arg-type]
    )
    return True


def capture_unexpected_worker_exception(
    exc: BaseException,
    *,
    job_id: UUID | str,
    task: str,
    queue: str,
    attempt: int,
    worker_id: str,
) -> bool:
    """Report unexpected worker exceptions to Sentry with scrubbed job context.

    Expected task-level errors (``PermanentError`` and ``JobCancelledError``) are
    intentionally suppressed so they do not alert as infrastructure bugs.
    """
    if isinstance(exc, _EXPECTED_TASK_EXCEPTIONS):
        return False

    if not sentry_sdk.get_client().is_active():
        return False

    with sentry_sdk.new_scope() as scope:
        scope.set_tag("forge.task", task)
        scope.set_tag("forge.queue", queue)
        scope.set_tag("forge.worker_id", worker_id)
        scope.set_context(
            "forge_job",
            {
                "job_id": str(job_id),
                "task": task,
                "queue": queue,
                "attempt": attempt,
                "worker_id": worker_id,
            },
        )
        sentry_sdk.capture_exception(exc)
    return True
