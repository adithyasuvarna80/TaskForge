"""Typed response models for the TaskForge Python SDK."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any


def _parse_datetime(value: str | None) -> datetime | None:
    if value is None:
        return None
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"Expected timezone-aware ISO-8601 datetime, got {value!r}.")
    return parsed.astimezone(UTC)


@dataclass(frozen=True, slots=True)
class Job:
    """Typed representation of a TaskForge job returned by the API."""

    id: uuid.UUID
    queue: str
    task: str
    payload: dict[str, Any]
    state: str
    priority: int
    run_at: datetime
    attempts: int
    max_attempts: int
    timeout_s: int
    idempotency_key: str | None
    worker_id: str | None
    lease_expires_at: datetime | None
    last_error: str | None
    result: Any
    cancel_requested: bool
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    created: bool | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Job:
        """Construct a Job instance from a JSON API response dictionary."""
        run_at = _parse_datetime(data["run_at"])
        created_at = _parse_datetime(data["created_at"])
        assert run_at is not None and created_at is not None
        raw_created = data.get("created")
        return cls(
            id=uuid.UUID(str(data["id"])),
            queue=str(data["queue"]),
            task=str(data["task"]),
            payload=dict(data.get("payload") or {}),
            state=str(data["state"]),
            priority=int(data["priority"]),
            run_at=run_at,
            attempts=int(data["attempts"]),
            max_attempts=int(data["max_attempts"]),
            timeout_s=int(data["timeout_s"]),
            idempotency_key=data.get("idempotency_key"),
            worker_id=data.get("worker_id"),
            lease_expires_at=_parse_datetime(data.get("lease_expires_at")),
            last_error=data.get("last_error"),
            result=data.get("result"),
            cancel_requested=bool(data.get("cancel_requested", False)),
            created_at=created_at,
            started_at=_parse_datetime(data.get("started_at")),
            finished_at=_parse_datetime(data.get("finished_at")),
            created=bool(raw_created) if raw_created is not None else None,
        )


@dataclass(frozen=True, slots=True)
class JobList:
    """Cursor-paginated list of jobs."""

    results: list[Job]
    next_cursor: str | None
    has_more: bool

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> JobList:
        """Construct a JobList from a JSON API response dictionary."""
        return cls(
            results=[Job.from_dict(item) for item in data.get("results", [])],
            next_cursor=data.get("next_cursor"),
            has_more=bool(data.get("has_more", False)),
        )


@dataclass(frozen=True, slots=True)
class BulkEnqueueResult:
    """Result returned by bulk job enqueueing."""

    count: int
    jobs: list[Job]
    created_count: int | None = None
    deduplicated_count: int | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> BulkEnqueueResult:
        """Construct a BulkEnqueueResult from a JSON API response dictionary."""
        raw_created_count = data.get("created_count")
        raw_dedup_count = data.get("deduplicated_count")
        return cls(
            count=int(data["count"]),
            jobs=[Job.from_dict(item) for item in data.get("jobs", [])],
            created_count=int(raw_created_count) if raw_created_count is not None else None,
            deduplicated_count=int(raw_dedup_count) if raw_dedup_count is not None else None,
        )
