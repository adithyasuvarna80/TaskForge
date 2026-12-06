"""Unit tests for exponential retry backoff boundaries (Prompt 7.1)."""

from __future__ import annotations

import pytest

from forge.sql import compute_retry_delay_s


def _max_rng(lo: float, hi: float) -> float:
    return hi


def _min_rng(lo: float, hi: float) -> float:
    return lo


def test_backoff_ceiling_boundaries_and_full_jitter() -> None:
    """Backoff grows exponentially from base (2s) up to cap (3600s) with 0 floor."""
    # Minimum bound under full jitter is always 0.0
    for attempt in (1, 2, 5, 12, 100):
        assert compute_retry_delay_s(attempt, rng=_min_rng) == 0.0

    # Maximum ceiling progression: 2 * 2^(attempt - 1) until capped at 3600s
    assert compute_retry_delay_s(1, rng=_max_rng) == 2.0
    assert compute_retry_delay_s(2, rng=_max_rng) == 4.0
    assert compute_retry_delay_s(3, rng=_max_rng) == 8.0
    assert compute_retry_delay_s(11, rng=_max_rng) == 2048.0
    assert compute_retry_delay_s(12, rng=_max_rng) == 3600.0
    assert compute_retry_delay_s(50, rng=_max_rng) == 3600.0
    # Extreme high attempt values must not raise OverflowError (clamped exponent)
    assert compute_retry_delay_s(10_000, rng=_max_rng) == 3600.0


def test_backoff_rejects_invalid_inputs() -> None:
    with pytest.raises(ValueError):
        compute_retry_delay_s(0)
    with pytest.raises(ValueError):
        compute_retry_delay_s(-1)
    with pytest.raises(ValueError):
        compute_retry_delay_s(1, base_s=0.0)
    with pytest.raises(ValueError):
        compute_retry_delay_s(1, cap_s=-5.0)
