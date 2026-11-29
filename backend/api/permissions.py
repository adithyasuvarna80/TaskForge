"""DRF permission classes for TaskForge API endpoints."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from rest_framework.permissions import SAFE_METHODS, BasePermission
from rest_framework.request import Request

if TYPE_CHECKING:
    from rest_framework.views import APIView

DEMO_READONLY_GROUP = "demo_readonly"


def is_demo_user(user: Any) -> bool:
    """Return True if the authenticated Django user belongs to the demo read-only group."""
    if not user or not getattr(user, "is_authenticated", False):
        return False
    return bool(user.groups.filter(name=DEMO_READONLY_GROUP).exists())


class NotDemoReadOnly(BasePermission):
    """Allow safe read operations for demo users, blocking all mutating requests."""

    message = "Demo users have read-only access and cannot perform mutating operations."

    def has_permission(self, request: Request, view: APIView) -> bool:
        if request.method in SAFE_METHODS:
            return True
        return not is_demo_user(request.user)
