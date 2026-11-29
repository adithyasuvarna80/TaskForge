"""Exception hierarchy for the TaskForge Python SDK."""

from __future__ import annotations

from typing import Any


class TaskForgeError(Exception):
    """Base exception for all TaskForge SDK errors."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        code: str | None = None,
        details: Any = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.code = code
        self.details = details


class AuthenticationError(TaskForgeError):
    """Raised on HTTP 401 authentication failures."""


class PermissionDeniedError(TaskForgeError):
    """Raised on HTTP 403 authorization failures."""


class NotFoundError(TaskForgeError):
    """Raised on HTTP 404 resource lookup failures."""


class ValidationError(TaskForgeError):
    """Raised on HTTP 400 or 422 request validation errors."""


class RateLimitError(TaskForgeError):
    """Raised on HTTP 429 rate-limit responses."""


class ServerError(TaskForgeError):
    """Raised on HTTP 5xx server failures."""


class TimeoutError(TaskForgeError):
    """Raised when an HTTP request times out."""


class ConnectionError(TaskForgeError):
    """Raised when a network connection error occurs."""
