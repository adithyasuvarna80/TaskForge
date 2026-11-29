"""Pure Python 3.12 standard-library UUIDv7 generator (RFC 9562)."""

from __future__ import annotations

import secrets
import threading
import time
import uuid

_lock = threading.Lock()
_last_ts_ms = -1
_last_rand_a = 0


def uuid7() -> uuid.UUID:
    """Generate an RFC 9562 UUIDv7 using Python 3.12 standard-library modules.

    Monotonicity guarantee:
        Sub-millisecond ordering is **process-local** only (enforced per Python
        process via ``_lock``). Monotonic ordering is not guaranteed across
        separate processes, containers, or hosts, or across backward system
        clock jumps between process restarts.
    """
    global _last_ts_ms, _last_rand_a

    with _lock:
        ts_ms = time.time_ns() // 1_000_000
        if ts_ms <= _last_ts_ms:
            ts_ms = _last_ts_ms
            _last_rand_a += 1
            if _last_rand_a > 0xFFF:
                ts_ms += 1
                _last_rand_a = secrets.randbits(11)
        else:
            # Leave headroom in the top bit for intra-millisecond increments.
            _last_rand_a = secrets.randbits(11)

        _last_ts_ms = ts_ms
        rand_a = _last_rand_a

    rand_b = secrets.randbits(62)
    value = (
        ((ts_ms & 0xFFFF_FFFF_FFFF) << 80)
        | (0x7 << 76)
        | ((rand_a & 0xFFF) << 64)
        | (0b10 << 62)
        | (rand_b & 0x3FFF_FFFF_FFFF_FFFF)
    )
    return uuid.UUID(int=value)
