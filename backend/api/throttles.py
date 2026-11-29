"""Rate limiting configuration and documentation for TaskForge.

Important limitation of Django's default ``LocMemCache``:
    When running with ``LocMemCache``, throttle counters live in process memory.
    In single-process embedded mode (one Uvicorn worker), counters are shared
    across requests. In multi-process or multi-instance distributed deployments,
    each API worker maintains independent counters, making effective limits
    per-process rather than globally enforced across instances. Production
    multi-instance deployments should configure a shared cache backend (e.g.,
    Redis or PostgreSQL-backed cache) in Django ``CACHES``.
"""

from __future__ import annotations

from rest_framework.throttling import UserRateThrottle


class EnqueueRateThrottle(UserRateThrottle):
    """Throttle scope dedicated to job enqueue endpoints."""

    scope = "enqueue"
