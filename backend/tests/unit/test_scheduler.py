"""Unit tests for cron validation, UTC next_run_at calculation, and delay validation."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

import pytest

from forge.enqueue import enqueue
from forge.scheduler.cron import compute_next_run_at, validate_cron_expression


def test_validate_cron_expression_accepts_standard_and_rejects_invalid() -> None:
    """validate_cron_expression accepts valid 5-field crons and rejects malformed ones."""
    assert validate_cron_expression("  */5 * * * *  ") == "*/5 * * * *"
    assert validate_cron_expression("0 0 1 * *") == "0 0 1 * *"

    for bad in ("", "   ", "not a cron", "60 * * * *", "* * *", "* * * * * * *"):
        with pytest.raises(ValueError):
            validate_cron_expression(bad)


def test_compute_next_run_at_utc_and_calendar_edges() -> None:
    """compute_next_run_at returns UTC-aware datetimes across month-end and leap boundaries."""
    base_offset = datetime(2024, 2, 28, 23, 30, tzinfo=timezone(timedelta(hours=5, minutes=30)))
    next_leap = compute_next_run_at("0 0 29 2 *", after=base_offset)
    assert next_leap.utcoffset() == timedelta(0)
    assert next_leap == datetime(2024, 2, 29, 0, 0, tzinfo=UTC)

    month_end = compute_next_run_at("0 0 31 * *", after=datetime(2026, 2, 1, 0, 0, tzinfo=UTC))
    assert month_end == datetime(2026, 3, 31, 0, 0, tzinfo=UTC)


def test_enqueue_rejects_non_finite_delay_seconds() -> None:
    """delay_seconds must reject NaN, inf, and negative values cleanly."""
    for bad in (-1.0, float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValueError, match="delay_seconds"):
            enqueue("send_email", {"a": 1}, delay_seconds=bad)
