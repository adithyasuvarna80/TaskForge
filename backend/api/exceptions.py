"""Consistent DRF exception handling for TaskForge REST endpoints."""

from __future__ import annotations

from typing import Any

from rest_framework import status
from rest_framework.exceptions import (
    APIException,
    AuthenticationFailed,
    NotAuthenticated,
    NotFound,
    PermissionDenied,
    Throttled,
    ValidationError,
)
from rest_framework.response import Response
from rest_framework.views import exception_handler


def _error_code_for_exception(exc: Exception) -> str:
    if isinstance(exc, ValidationError):
        return "validation_error"
    if isinstance(exc, (AuthenticationFailed, NotAuthenticated)):
        return "authentication_failed"
    if isinstance(exc, PermissionDenied):
        return "permission_denied"
    if isinstance(exc, NotFound):
        return "not_found"
    if isinstance(exc, Throttled):
        return "throttled"
    if isinstance(exc, APIException):
        return str(exc.default_code)
    return "internal_error"


def taskforge_exception_handler(
    exc: Exception,
    context: dict[str, Any],
) -> Response | None:
    """Wrap DRF errors into a consistent JSON envelope without leaking internals."""
    response = exception_handler(exc, context)
    if response is None:
        return Response(
            {
                "error": {
                    "code": "internal_error",
                    "message": "An unexpected internal error occurred.",
                    "details": None,
                }
            },
            status=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )

    code = _error_code_for_exception(exc)
    detail = response.data
    if isinstance(detail, dict) and "detail" in detail and len(detail) == 1:
        message = str(detail["detail"])
        details: Any = None
    elif isinstance(exc, ValidationError):
        message = "Request validation failed."
        details = detail
    else:
        message = str(getattr(exc, "detail", "Request failed."))
        details = detail

    response.data = {
        "error": {
            "code": code,
            "message": message,
            "details": details,
        }
    }
    return response
