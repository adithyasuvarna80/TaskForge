"""Unit tests for the Python 3.12 standard-library UUIDv7 generator."""

from __future__ import annotations

import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from forge.ids import uuid7


def test_uuid7_version_and_variant() -> None:
    """Generated UUIDs must have version 7 and RFC 4122/9562 variant."""
    generated = uuid7()
    assert isinstance(generated, uuid.UUID)
    assert generated.version == 7
    assert generated.variant == uuid.RFC_4122


def test_uuid7_timestamp_and_monotonic_ordering() -> None:
    """UUIDv7 must embed millisecond Unix time and remain strictly ordered."""
    before_ms = time.time_ns() // 1_000_000
    batch = [uuid7() for _ in range(250)]
    time.sleep(0.003)
    later = uuid7()
    after_ms = time.time_ns() // 1_000_000

    assert batch == sorted(batch)
    assert len(set(batch)) == len(batch)
    assert batch[-1] < later

    embedded_ms = later.int >> 80
    assert before_ms <= embedded_ms <= after_ms + 50


def test_uuid7_uniqueness_across_threads() -> None:
    """Concurrent UUIDv7 generation must produce globally unique, valid v7 UUIDs."""
    total = 10_000

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda _: uuid7(), range(total)))

    assert len(results) == total
    assert len(set(results)) == total
    assert all(u.version == 7 and u.variant == uuid.RFC_4122 for u in results)
