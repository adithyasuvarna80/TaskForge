"""Dead-Letter Queue (DLQ) inspection, error grouping, and safe replay helpers."""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

from forge.models import Job
from forge.sql import replay_dead_jobs, replay_job

_UUID_RE = re.compile(
    r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
)
_HEX_RE = re.compile(r"\b0x[0-9a-fA-F]+\b")
_NUM_RE = re.compile(r"\b\d+\b")
_WS_RE = re.compile(r"\s+")


def normalize_error_signature(error: str | None) -> str:
    """Collapse volatile tokens (UUIDs, hex addresses, numbers) to group related errors."""
    if not error or not error.strip():
        return "unknown error"
    normalized = _UUID_RE.sub("<uuid>", error)
    normalized = _HEX_RE.sub("<hex>", normalized)
    normalized = _NUM_RE.sub("<num>", normalized)
    normalized = _WS_RE.sub(" ", normalized).strip()
    return normalized[:240]


@dataclass(frozen=True, slots=True)
class DLQErrorGroup:
    """Summary of related dead jobs sharing the same task and normalized error signature."""

    task: str
    error_signature: str
    sample_error: str | None
    count: int
    latest_failed_at: datetime | None
    job_ids: list[UUID]

    def to_dict(self) -> dict[str, Any]:
        """Serialize group summary into a JSON-friendly dictionary."""
        return {
            "task": self.task,
            "error_signature": self.error_signature,
            "sample_error": self.sample_error,
            "count": self.count,
            "latest_failed_at": (
                self.latest_failed_at.isoformat() if self.latest_failed_at else None
            ),
            "job_ids": [str(jid) for jid in self.job_ids],
        }


def group_dead_errors(jobs: Iterable[Job]) -> list[DLQErrorGroup]:
    """Group dead jobs by ``(task, normalize_error_signature(last_error))``."""
    buckets: dict[tuple[str, str], list[Job]] = defaultdict(list)
    for job in jobs:
        sig = normalize_error_signature(job.last_error)
        buckets[(job.task, sig)].append(job)

    groups: list[DLQErrorGroup] = []
    for (task_name, sig), members in buckets.items():
        latest_failed = max(
            (m.finished_at or m.created_at for m in members),
            default=None,
        )
        groups.append(
            DLQErrorGroup(
                task=task_name,
                error_signature=sig,
                sample_error=members[0].last_error,
                count=len(members),
                latest_failed_at=latest_failed,
                job_ids=[m.id for m in members],
            )
        )

    groups.sort(
        key=lambda g: (
            -g.count,
            -(g.latest_failed_at.timestamp() if g.latest_failed_at else 0.0),
            g.task,
        )
    )
    return groups


__all__ = [
    "DLQErrorGroup",
    "group_dead_errors",
    "normalize_error_signature",
    "replay_dead_jobs",
    "replay_job",
]
