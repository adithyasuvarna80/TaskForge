"""Cron expression validation and timezone-aware UTC tick calculation."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import cast

from croniter import croniter


def validate_cron_expression(cron_expression: str) -> str:
    """Validate and normalize a standard 5-field cron expression."""
    if not isinstance(cron_expression, str) or not cron_expression.strip():
        raise ValueError("cron_expression must be a non-empty string.")
    normalized = " ".join(cron_expression.strip().split())
    if len(normalized.split(" ")) != 5:
        raise ValueError("cron_expression must contain exactly 5 space-separated fields.")
    if not croniter.is_valid(normalized):
        raise ValueError(f"Invalid cron expression: {normalized!r}.")
    return normalized


def compute_next_run_at(
    cron_expression: str,
    *,
    after: datetime | None = None,
) -> datetime:
    """Compute the next scheduled UTC execution timestamp strictly after ``after``."""
    normalized = validate_cron_expression(cron_expression)
    if after is not None:
        if after.tzinfo is None or after.utcoffset() is None:
            raise ValueError("after must be a timezone-aware datetime.")
        base_utc = after.astimezone(UTC)
    else:
        base_utc = datetime.now(tz=UTC)

    iterator = croniter(normalized, base_utc)
    next_dt = cast(datetime, iterator.get_next(datetime))
    if next_dt.tzinfo is None:
        return next_dt.replace(tzinfo=UTC)
    return next_dt.astimezone(UTC)
