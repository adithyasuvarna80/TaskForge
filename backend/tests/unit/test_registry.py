"""Unit tests for backend/forge/registry.py (task registry and JobContext)."""

from __future__ import annotations

import ast
import threading
from collections.abc import Generator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
import structlog

from forge.registry import (
    DuplicateTaskError,
    JobCancelledError,
    JobContext,
    PermanentError,
    TaskDefinition,
    TaskNotFoundError,
    clear_registry,
    get_task,
    list_tasks,
    task,
)


@pytest.fixture(autouse=True)
def _isolated_registry() -> Generator[None, None, None]:
    """Ensure each test starts and ends with an empty module-level registry."""
    clear_registry()
    yield
    clear_registry()


def test_task_decorator_registers_and_returns_original_callable() -> None:
    """@task registers metadata and returns the original function unchanged."""

    def raw_handler(ctx: JobContext, payload: dict[str, Any]) -> str:
        return f"sent:{payload['to']}:{ctx.attempt}"

    decorated = task("send_email", queue="emails", max_attempts=5)(raw_handler)

    assert decorated is raw_handler

    definition = get_task("send_email")
    assert isinstance(definition, TaskDefinition)
    assert definition.name == "send_email"
    assert definition.handler is raw_handler
    assert definition.queue == "emails"
    assert definition.max_attempts == 5
    assert definition.timeout_s is None

    ctx = JobContext(job_id=uuid4(), attempt=2, max_attempts=5, queue="emails", task="send_email")
    assert decorated(ctx, {"to": "user@example.com"}) == "sent:user@example.com:2"


def test_task_decorator_defaults_and_optional_timeout() -> None:
    """@task uses sensible defaults and supports optional positive timeout_s."""

    @task("default_job")
    def default_job(ctx: JobContext, payload: dict[str, Any]) -> None:
        return None

    @task("timed_job", timeout_s=45)
    def timed_job(ctx: JobContext, payload: dict[str, Any]) -> None:
        return None

    default_def = get_task("default_job")
    assert default_def.queue == "default"
    assert default_def.max_attempts == 3
    assert default_def.timeout_s is None

    timed_def = get_task("timed_job")
    assert timed_def.timeout_s == 45


def test_duplicate_task_registration_raises() -> None:
    """Registering two handlers under the same task name raises DuplicateTaskError."""

    @task("send_email")
    def first(ctx: JobContext, payload: dict[str, Any]) -> None:
        return None

    with pytest.raises(DuplicateTaskError, match="send_email"):

        @task("send_email")
        def second(ctx: JobContext, payload: dict[str, Any]) -> None:
            return None


@pytest.mark.parametrize(
    "valid_name",
    [
        "send_email",
        "emails.send-v2",
        "task1",
        "A",
        "x" * 255,
    ],
)
def test_task_accepts_valid_task_names(valid_name: str) -> None:
    """Valid task names following ^[A-Za-z0-9][A-Za-z0-9._-]*$ are accepted."""

    @task(valid_name)
    def handler(ctx: JobContext, payload: dict[str, Any]) -> None:
        return None

    assert get_task(valid_name).name == valid_name


@pytest.mark.parametrize(
    ("kwargs", "expected_match"),
    [
        ({"name": ""}, "task name"),
        ({"name": "   "}, "task name"),
        ({"name": " send_email"}, "task name"),
        ({"name": "send_email "}, "task name"),
        ({"name": "send email"}, "task name"),
        ({"name": "send\nemail"}, "task name"),
        ({"name": ".send_email"}, "task name"),
        ({"name": "_send_email"}, "task name"),
        ({"name": "-send_email"}, "task name"),
        ({"name": "send/email"}, "task name"),
        ({"name": "send@email"}, "task name"),
        ({"name": "x" * 256}, "255"),
        ({"name": "valid", "queue": ""}, "queue"),
        ({"name": "valid", "queue": "q" * 129}, "128"),
        ({"name": "valid", "max_attempts": 0}, "max_attempts"),
        ({"name": "valid", "max_attempts": -1}, "max_attempts"),
        ({"name": "valid", "max_attempts": True}, "max_attempts"),
        ({"name": "valid", "timeout_s": 0}, "timeout_s"),
        ({"name": "valid", "timeout_s": -10}, "timeout_s"),
        ({"name": "valid", "timeout_s": False}, "timeout_s"),
    ],
)
def test_task_validation_rejects_invalid_metadata(
    kwargs: dict[str, Any],
    expected_match: str,
) -> None:
    """Invalid task names or metadata raise ValueError at decoration time."""
    with pytest.raises(ValueError, match=expected_match):

        @task(**kwargs)
        def bad_task(ctx: JobContext, payload: dict[str, Any]) -> None:
            return None


def test_unknown_task_raises_task_not_found_error() -> None:
    """Resolving an unregistered task name raises TaskNotFoundError."""
    with pytest.raises(TaskNotFoundError, match="does_not_exist"):
        get_task("does_not_exist")


def test_clear_registry_and_list_tasks() -> None:
    """list_tasks returns registered tasks and clear_registry empties the registry."""

    @task("task_a")
    def task_a(ctx: JobContext, payload: dict[str, Any]) -> None:
        return None

    @task("task_b")
    def task_b(ctx: JobContext, payload: dict[str, Any]) -> None:
        return None

    assert {t.name for t in list_tasks()} == {"task_a", "task_b"}

    clear_registry()
    assert list_tasks() == []
    with pytest.raises(TaskNotFoundError):
        get_task("task_a")


def test_registry_is_thread_safe_under_concurrent_registration() -> None:
    """Concurrent unique registrations all succeed and duplicate races fail cleanly."""

    def register_unique(index: int) -> str:
        name = f"concurrent_task_{index}"

        @task(name)
        def _fn(ctx: JobContext, payload: dict[str, Any]) -> int:
            return index

        return name

    with ThreadPoolExecutor(max_workers=8) as pool:
        names = list(pool.map(register_unique, range(40)))

    assert len(list_tasks()) == 40
    assert {t.name for t in list_tasks()} == set(names)

    def try_duplicate(_: int) -> bool:
        try:

            @task("shared_race_task")
            def _dup(ctx: JobContext, payload: dict[str, Any]) -> None:
                return None

            return True
        except DuplicateTaskError:
            return False

    with ThreadPoolExecutor(max_workers=8) as pool:
        outcomes = list(pool.map(try_duplicate, range(16)))

    assert outcomes.count(True) == 1
    assert outcomes.count(False) == 15


def test_job_context_binds_metadata_to_structlog_logger() -> None:
    """JobContext exposes job metadata and binds it to its structlog logger."""
    job_id = uuid4()
    ctx = JobContext(
        job_id=job_id,
        attempt=2,
        max_attempts=5,
        queue="emails",
        task="send_email",
    )

    assert ctx.job_id == job_id
    assert ctx.attempt == 2
    assert ctx.max_attempts == 5
    assert ctx.queue == "emails"
    assert ctx.task == "send_email"

    with structlog.testing.capture_logs() as captured:
        ctx.logger.info("processing_email", recipient="a@example.com")

    assert len(captured) == 1
    event = captured[0]
    assert event["event"] == "processing_email"
    assert event["job_id"] == str(job_id)
    assert event["attempt"] == 2
    assert event["queue"] == "emails"
    assert event["task"] == "send_email"
    assert event["recipient"] == "a@example.com"


def test_job_context_check_cancelled_with_event_and_callback() -> None:
    """check_cancelled() does not raise unless event or callback signals cancellation."""
    cancel_event = threading.Event()
    ctx_event = JobContext(
        job_id=uuid4(),
        attempt=1,
        cancel_event=cancel_event,
    )
    ctx_event.check_cancelled()

    cancel_event.set()
    with pytest.raises(JobCancelledError):
        ctx_event.check_cancelled()

    cancelled_flag = False

    def checker() -> bool:
        return cancelled_flag

    ctx_cb = JobContext(
        job_id=uuid4(),
        attempt=1,
        cancel_checker=checker,
    )
    ctx_cb.check_cancelled()

    cancelled_flag = True
    with pytest.raises(JobCancelledError):
        ctx_cb.check_cancelled()


def test_permanent_error_is_distinct_exception() -> None:
    """PermanentError signals non-retryable failures."""
    err = PermanentError("invalid recipient address")
    assert isinstance(err, Exception)
    assert str(err) == "invalid recipient address"


def test_forge_registry_does_not_import_api() -> None:
    """Engine isolation: forge/registry.py must never import from api."""
    registry_path = Path(__file__).resolve().parents[2] / "forge" / "registry.py"
    tree = ast.parse(registry_path.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert not alias.name.startswith("api"), f"Forbidden import: {alias.name}"
        elif isinstance(node, ast.ImportFrom) and node.module:
            assert not node.module.startswith("api"), f"Forbidden import: {node.module}"
