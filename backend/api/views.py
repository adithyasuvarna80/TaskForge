"""REST API views, health/readiness probes, and auth endpoints for TaskForge."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

import structlog
from django.contrib.auth.models import User
from django.db import DatabaseError, connection, transaction
from django.db.models import Count, Q
from django.http import HttpRequest, JsonResponse
from rest_framework import status
from rest_framework.exceptions import NotFound, ValidationError
from rest_framework.permissions import AllowAny, BasePermission, IsAuthenticated
from rest_framework.request import Request
from rest_framework.response import Response
from rest_framework.views import APIView
from rest_framework_simplejwt.authentication import JWTAuthentication
from rest_framework_simplejwt.views import TokenObtainPairView, TokenRefreshView

from api.auth import generate_api_key
from api.models import APIKey
from api.permissions import NotDemoReadOnly
from api.serializers import (
    APIKeyCreateSerializer,
    APIKeySerializer,
    BulkJobEnqueueSerializer,
    JobEnqueueSerializer,
    JobSerializer,
    QueueSerializer,
    TaskForgeTokenObtainPairSerializer,
)
from api.throttles import EnqueueRateThrottle
from forge.enqueue import enqueue_with_status
from forge.models import Job, JobState, Queue

logger = structlog.get_logger("api.health")

DEFAULT_PAGE_LIMIT = 50
MAX_PAGE_LIMIT = 100


def healthz(request: HttpRequest) -> JsonResponse:
    """Process liveness probe. Never executes database queries."""
    return JsonResponse({"status": "ok"}, status=200)


def readyz(request: HttpRequest) -> JsonResponse:
    """Service readiness probe. Verifies PostgreSQL connectivity via SELECT 1."""
    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT 1")
            cursor.fetchone()
    except DatabaseError as exc:
        logger.warning("readiness_check_failed", error=str(exc))
        return JsonResponse(
            {"status": "not_ready", "database": "unavailable"},
            status=503,
        )

    return JsonResponse({"status": "ready", "database": "ok"}, status=200)


def _parse_iso_datetime(raw: str, field_name: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValidationError({field_name: "Invalid ISO-8601 datetime."}) from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValidationError({field_name: "Datetime filter must include a timezone offset."})
    return parsed.astimezone(UTC)


def _parse_page_limit(raw: str | None) -> int:
    if raw is None:
        return DEFAULT_PAGE_LIMIT
    try:
        limit = int(raw)
    except ValueError as exc:
        raise ValidationError({"limit": "limit must be an integer."}) from exc
    if limit < 1 or limit > MAX_PAGE_LIMIT:
        raise ValidationError({"limit": f"limit must be between 1 and {MAX_PAGE_LIMIT}."})
    return limit


def _parse_uuid(raw: str, field_name: str) -> uuid.UUID:
    try:
        return uuid.UUID(raw)
    except ValueError as exc:
        raise ValidationError({field_name: f"Invalid UUID for {field_name}."}) from exc


class JobListCreateView(APIView):
    """List jobs with keyset pagination or enqueue a single job."""

    def get_throttles(self) -> list[Any]:
        if self.request.method == "POST":
            return [EnqueueRateThrottle()]
        return super().get_throttles()

    def get(self, request: Request) -> Response:
        """List jobs filtered by queue, state, task, and created_at with UUIDv7 keyset cursor."""
        qs = Job.objects.select_related("queue").order_by("-id")

        queue_param = request.query_params.get("queue")
        if queue_param:
            qs = qs.filter(queue_id=queue_param)

        state_param = request.query_params.get("state")
        if state_param:
            if state_param not in JobState.values:
                raise ValidationError({"state": f"Invalid state '{state_param}'."})
            qs = qs.filter(state=state_param)

        task_param = request.query_params.get("task")
        if task_param:
            qs = qs.filter(task=task_param)

        created_after = request.query_params.get("created_after")
        if created_after:
            qs = qs.filter(created_at__gte=_parse_iso_datetime(created_after, "created_after"))

        created_before = request.query_params.get("created_before")
        if created_before:
            qs = qs.filter(created_at__lte=_parse_iso_datetime(created_before, "created_before"))

        cursor_param = request.query_params.get("cursor")
        if cursor_param:
            cursor_uuid = _parse_uuid(cursor_param, "cursor")
            qs = qs.filter(id__lt=cursor_uuid)

        limit = _parse_page_limit(request.query_params.get("limit"))
        rows = list(qs[: limit + 1])
        has_more = len(rows) > limit
        page_rows = rows[:limit]
        next_cursor = str(page_rows[-1].id) if has_more and page_rows else None

        serializer = JobSerializer(page_rows, many=True)
        return Response(
            {
                "results": serializer.data,
                "next_cursor": next_cursor,
                "has_more": has_more,
            },
            status=status.HTTP_200_OK,
        )

    def post(self, request: Request) -> Response:
        """Validate payload and enqueue a single job via forge.enqueue."""
        serializer = JobEnqueueSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        data = serializer.validated_data

        try:
            job, created = enqueue_with_status(
                data["task"],
                data["payload"],
                queue=data["queue"],
                priority=data["priority"],
                run_at=data["run_at"],
                delay_seconds=data["delay_seconds"],
                max_attempts=data["max_attempts"],
                timeout_s=data["timeout_s"],
                idempotency_key=data["idempotency_key"],
            )
        except (TypeError, ValueError) as exc:
            raise ValidationError({"detail": str(exc)}) from exc

        http_status = status.HTTP_201_CREATED if created else status.HTTP_200_OK
        return Response(JobSerializer(job).data, status=http_status)


class JobBulkCreateView(APIView):
    """Atomically enqueue up to 1,000 jobs in a single transaction."""

    throttle_classes = [EnqueueRateThrottle]

    def post(self, request: Request) -> Response:
        """Validate all items and enqueue them in an all-or-nothing transaction."""
        serializer = BulkJobEnqueueSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        items: list[dict[str, Any]] = serializer.validated_data["jobs"]

        results: list[dict[str, Any]] = []
        created_count = 0
        deduplicated_count = 0

        with transaction.atomic():
            for item in items:
                try:
                    job, created = enqueue_with_status(
                        item["task"],
                        item["payload"],
                        queue=item["queue"],
                        priority=item["priority"],
                        run_at=item["run_at"],
                        delay_seconds=item["delay_seconds"],
                        max_attempts=item["max_attempts"],
                        timeout_s=item["timeout_s"],
                        idempotency_key=item["idempotency_key"],
                    )
                except (TypeError, ValueError) as exc:
                    raise ValidationError({"detail": str(exc)}) from exc

                serialized = dict(JobSerializer(job).data)
                serialized["created"] = created
                results.append(serialized)
                if created:
                    created_count += 1
                else:
                    deduplicated_count += 1

        return Response(
            {
                "count": len(results),
                "created_count": created_count,
                "deduplicated_count": deduplicated_count,
                "jobs": results,
            },
            status=status.HTTP_201_CREATED,
        )


class JobDetailView(APIView):
    """Retrieve a single job by UUID."""

    def get(self, request: Request, job_id: str) -> Response:
        """Return full details for the requested job ID."""
        parsed_id = _parse_uuid(job_id, "id")
        try:
            job = Job.objects.select_related("queue").get(pk=parsed_id)
        except Job.DoesNotExist as exc:
            raise NotFound("Job not found.") from exc
        return Response(JobSerializer(job).data, status=status.HTTP_200_OK)


class QueueListView(APIView):
    """List queues with single-query aggregated per-state counts."""

    def get(self, request: Request) -> Response:
        """Return all queues and their job counts per state."""
        queues = Queue.objects.annotate(
            queued_count=Count("jobs", filter=Q(jobs__state=JobState.QUEUED)),
            running_count=Count("jobs", filter=Q(jobs__state=JobState.RUNNING)),
            succeeded_count=Count("jobs", filter=Q(jobs__state=JobState.SUCCEEDED)),
            dead_count=Count("jobs", filter=Q(jobs__state=JobState.DEAD)),
            cancelled_count=Count("jobs", filter=Q(jobs__state=JobState.CANCELLED)),
        ).order_by("name")
        serializer = QueueSerializer(queues, many=True)
        return Response({"results": serializer.data}, status=status.HTTP_200_OK)


class TaskForgeTokenObtainPairView(TokenObtainPairView):
    """Issue JWT access and refresh tokens for dashboard users."""

    throttle_scope = "auth_login"
    serializer_class = TaskForgeTokenObtainPairSerializer

    def get_permissions(self) -> list[BasePermission]:
        return [AllowAny()]


class TaskForgeTokenRefreshView(TokenRefreshView):
    """Refresh an expired JWT access token."""

    throttle_scope = "auth_login"

    def get_permissions(self) -> list[BasePermission]:
        return [AllowAny()]


class APIKeyListCreateView(APIView):
    """List or create hashed application API keys (dashboard JWT users only)."""

    authentication_classes = [JWTAuthentication]
    permission_classes = [IsAuthenticated, NotDemoReadOnly]
    throttle_scope = "api_keys"

    def get(self, request: Request) -> Response:
        """List API keys without exposing hashes or raw credentials."""
        user = request.user
        assert isinstance(user, User)
        keys = APIKey.objects.filter(created_by=user).order_by("-created_at")
        return Response(
            {"results": APIKeySerializer(keys, many=True).data},
            status=status.HTTP_200_OK,
        )

    def post(self, request: Request) -> Response:
        """Create a new API key and return its raw secret once."""
        serializer = APIKeyCreateSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        user = request.user
        assert isinstance(user, User)
        api_key, raw_key = generate_api_key(
            name=serializer.validated_data["name"],
            created_by=user,
        )
        data = dict(APIKeySerializer(api_key).data)
        data["key"] = raw_key
        return Response(data, status=status.HTTP_201_CREATED)


class APIKeyRevokeView(APIView):
    """Revoke an existing API key."""

    authentication_classes = [JWTAuthentication]
    permission_classes = [IsAuthenticated, NotDemoReadOnly]
    throttle_scope = "api_keys"

    def post(self, request: Request, key_id: str) -> Response:
        """Mark an API key as revoked."""
        parsed_id = _parse_uuid(key_id, "id")
        user = request.user
        assert isinstance(user, User)
        try:
            api_key = APIKey.objects.get(pk=parsed_id, created_by=user)
        except APIKey.DoesNotExist as exc:
            raise NotFound("API key not found.") from exc
        api_key.revoke()
        return Response(APIKeySerializer(api_key).data, status=status.HTTP_200_OK)
