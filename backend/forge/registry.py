"""Thread-safe task registry, execution context, and task control exceptions."""

from __future__ import annotations

import re
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, TypeVar
from uuid import UUID

import structlog

F = TypeVar("F", bound=Callable[..., Any])

_MAX_TASK_NAME_LENGTH = 255
_MAX_QUEUE_NAME_LENGTH = 128
# Task names must be 1..255 chars, start with an ASCII alphanumeric character,
# and contain only ASCII letters, digits, '.', '_', or '-' (no whitespace).
_TASK_NAME_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,254}$")


class TaskRegistryError(Exception):
    """Base exception for task registry errors."""


class DuplicateTaskError(TaskRegistryError):
    """Raised when registering a task name that is already registered."""


class TaskNotFoundError(TaskRegistryError):
    """Raised when resolving an unregistered task name."""


class PermanentError(Exception):
    """Raised by a task handler to fail a job permanently without retries."""


class JobCancelledError(Exception):
    """Raised when cooperative cancellation is observed via JobContext."""


def _validate_task_name(value: str) -> str:
    """Validate task name format: 1..255 chars matching ``^[A-Za-z0-9][A-Za-z0-9._-]*$``."""
    if not isinstance(value, str) or not value:
        raise ValueError("task name must be a non-empty string.")
    if len(value) > _MAX_TASK_NAME_LENGTH:
        raise ValueError(f"task name length must not exceed {_MAX_TASK_NAME_LENGTH} characters.")
    if not _TASK_NAME_PATTERN.fullmatch(value):
        raise ValueError(
            "task name must start with an ASCII alphanumeric character and contain only "
            "ASCII letters, digits, '.', '_', or '-' without whitespace."
        )
    return value


def _validate_non_empty_name(value: str, *, field_label: str, max_length: int) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field_label} must be a non-empty string.")
    stripped = value.strip()
    if len(stripped) > max_length:
        raise ValueError(f"{field_label} length must not exceed {max_length} characters.")
    return stripped


def _validate_positive_int(value: int, *, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{field_name} must be an integer >= 1.")
    return value


@dataclass(slots=True)
class JobContext:
    """Execution context passed to every TaskForge task handler.

    Provides job/attempt metadata, a structured logger bound with job context,
    and thread-safe cooperative cancellation checking.
    """

    job_id: UUID
    attempt: int
    max_attempts: int = 1
    queue: str = "default"
    task: str = ""
    cancel_event: threading.Event | None = None
    cancel_checker: Callable[[], bool] | None = None
    logger: Any = field(default=None)

    def __post_init__(self) -> None:
        if self.logger is None:
            self.logger = structlog.get_logger("forge.task").bind(
                job_id=str(self.job_id),
                attempt=self.attempt,
                queue=self.queue,
                task=self.task,
            )

    def check_cancelled(self) -> None:
        """Raise JobCancelledError if cooperative cancellation has been requested."""
        if self.cancel_event is not None and self.cancel_event.is_set():
            raise JobCancelledError(f"Job {self.job_id} was cancelled.")
        if self.cancel_checker is not None and self.cancel_checker():
            raise JobCancelledError(f"Job {self.job_id} was cancelled.")


@dataclass(frozen=True, slots=True)
class TaskDefinition:
    """Registered task handler and its default execution metadata.

    Attributes:
        name: Unique task identifier (1..255 chars matching ``^[A-Za-z0-9][A-Za-z0-9._-]*$``).
        handler: Original callable invoked with `(ctx, payload)`.
        queue: Default queue name when not overridden at enqueue time.
        max_attempts: Default max attempts for this task (>= 1).
        timeout_s: Optional task-level soft timeout override in seconds (>= 1).
            When ``None``, the job or queue default timeout applies.
    """

    name: str
    handler: Callable[..., Any]
    queue: str = "default"
    max_attempts: int = 3
    timeout_s: int | None = None


class TaskRegistry:
    """Thread-safe registry mapping task names to TaskDefinition records."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._tasks: dict[str, TaskDefinition] = {}

    def register(
        self,
        name: str,
        handler: Callable[..., Any],
        *,
        queue: str = "default",
        max_attempts: int = 3,
        timeout_s: int | None = None,
    ) -> TaskDefinition:
        """Validate and register a task handler, rejecting duplicate names."""
        normalized_name = _validate_task_name(name)
        normalized_queue = _validate_non_empty_name(
            queue,
            field_label="queue",
            max_length=_MAX_QUEUE_NAME_LENGTH,
        )
        validated_max_attempts = _validate_positive_int(max_attempts, field_name="max_attempts")
        validated_timeout: int | None = None
        if timeout_s is not None:
            validated_timeout = _validate_positive_int(timeout_s, field_name="timeout_s")

        if not callable(handler):
            raise TypeError("Task handler must be callable.")

        definition = TaskDefinition(
            name=normalized_name,
            handler=handler,
            queue=normalized_queue,
            max_attempts=validated_max_attempts,
            timeout_s=validated_timeout,
        )

        with self._lock:
            if normalized_name in self._tasks:
                raise DuplicateTaskError(f"Task '{normalized_name}' is already registered.")
            self._tasks[normalized_name] = definition

        return definition

    def get(self, name: str) -> TaskDefinition:
        """Resolve a registered task definition by name or raise TaskNotFoundError."""
        normalized_name = _validate_task_name(name)
        with self._lock:
            definition = self._tasks.get(normalized_name)
        if definition is None:
            raise TaskNotFoundError(f"Task '{normalized_name}' is not registered.")
        return definition

    def list_all(self) -> list[TaskDefinition]:
        """Return a snapshot list of all currently registered tasks."""
        with self._lock:
            return list(self._tasks.values())

    def clear(self) -> None:
        """Remove all registered tasks (intended for test isolation)."""
        with self._lock:
            self._tasks.clear()


_DEFAULT_REGISTRY = TaskRegistry()


def task(
    name: str,
    *,
    queue: str = "default",
    max_attempts: int = 3,
    timeout_s: int | None = None,
) -> Callable[[F], F]:
    """Register a task handler under ``name`` and return the original callable."""

    def decorator(fn: F) -> F:
        _DEFAULT_REGISTRY.register(
            name,
            fn,
            queue=queue,
            max_attempts=max_attempts,
            timeout_s=timeout_s,
        )
        return fn

    return decorator


def get_task(name: str) -> TaskDefinition:
    """Resolve a task definition from the default module-level registry."""
    return _DEFAULT_REGISTRY.get(name)


def list_tasks() -> list[TaskDefinition]:
    """Return all task definitions from the default module-level registry."""
    return _DEFAULT_REGISTRY.list_all()


def clear_registry() -> None:
    """Clear the default module-level registry for test isolation."""
    _DEFAULT_REGISTRY.clear()
