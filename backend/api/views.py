"""REST API views, health/readiness probes, and auth endpoints for TaskForge."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

import structlog
from django.conf import settings
from django.contrib.auth.models import Group, User
from django.core.cache import cache
from django.db import DatabaseError, IntegrityError, connection, transaction
from django.db.models import Count, Prefetch, Q, TextField
from django.db.models.functions import Cast
from django.http import HttpRequest, HttpResponse, JsonResponse
from rest_framework import status
from rest_framework.exceptions import APIException, NotFound, PermissionDenied, ValidationError
from rest_framework.permissions import AllowAny, BasePermission, IsAuthenticated
from rest_framework.request import Request
from rest_framework.response import Response
from rest_framework.views import APIView
from rest_framework_simplejwt.authentication import JWTAuthentication
from rest_framework_simplejwt.tokens import RefreshToken
from rest_framework_simplejwt.views import TokenObtainPairView, TokenRefreshView

from api.auth import generate_api_key
from api.models import APIKey
from api.permissions import DEMO_READONLY_GROUP, NotDemoReadOnly
from api.serializers import (
    APIKeyCreateSerializer,
    APIKeySerializer,
    BulkJobEnqueueSerializer,
    DLQReplaySerializer,
    JobDetailSerializer,
    JobEnqueueSerializer,
    JobSerializer,
    QueueSerializer,
    ScheduleCreateSerializer,
    ScheduleSerializer,
    ScheduleUpdateSerializer,
    TaskForgeTokenObtainPairSerializer,
    WorkerSerializer,
)
from api.throttles import EnqueueRateThrottle
from forge.dlq import group_dead_errors, replay_dead_jobs, replay_job
from forge.enqueue import enqueue, enqueue_with_status
from forge.metrics import render_metrics_text
from forge.models import Attempt, Job, JobState, Queue, Schedule, Worker
from forge.scheduler.service import create_schedule, delete_schedule, update_schedule
from forge.sql import (
    cancel_job,
    get_overview_stats,
    refresh_gauge_metrics,
    set_queue_paused,
)

logger = structlog.get_logger("api.health")

_STATS_WINDOWS: dict[str, int] = {
    "5m": 300,
    "15m": 900,
    "1h": 3600,
    "6h": 21600,
    "24h": 86400,
    "7d": 604800,
}
_STATS_CACHE_TTL_S = 2


class ConflictError(APIException):
    """HTTP 409 Conflict exception formatted by taskforge_exception_handler."""

    status_code = status.HTTP_409_CONFLICT
    default_detail = "Operation conflicts with current resource state."
    default_code = "conflict"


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

        search_param = (request.query_params.get("search") or "").strip()
        if search_param:
            try:
                exact_uuid = uuid.UUID(search_param)
            except ValueError:
                qs = qs.annotate(id_text=Cast("id", output_field=TextField())).filter(
                    Q(id_text__icontains=search_param)
                    | Q(task__icontains=search_param)
                    | Q(last_error__icontains=search_param)
                )
            else:
                qs = qs.filter(id=exact_uuid)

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
    """Retrieve a single job by UUID including complete attempt history."""

    def get(self, request: Request, job_id: str) -> Response:
        """Return full details and ordered attempt history for the requested job ID."""
        parsed_id = _parse_uuid(job_id, "id")
        attempts_prefetch = Prefetch(
            "attempt_records",
            queryset=Attempt.objects.order_by("generation", "attempt_number", "id"),
        )
        try:
            job = (
                Job.objects.select_related("queue")
                .prefetch_related(attempts_prefetch)
                .get(pk=parsed_id)
            )
        except Job.DoesNotExist as exc:
            raise NotFound("Job not found.") from exc
        return Response(JobDetailSerializer(job).data, status=status.HTTP_200_OK)


class JobRetryView(APIView):
    """Replay a single dead job back to queued while preserving attempt history."""

    def post(self, request: Request, job_id: str) -> Response:
        """Transition a single dead job back to queued."""
        parsed_id = _parse_uuid(job_id, "id")
        outcome = replay_job(parsed_id)
        if outcome == "not_found":
            raise NotFound("Job not found.")
        if outcome != "queued":
            raise ConflictError("Only dead jobs can be retried.")

        attempts_prefetch = Prefetch(
            "attempt_records",
            queryset=Attempt.objects.order_by("generation", "attempt_number", "id"),
        )
        job = (
            Job.objects.select_related("queue")
            .prefetch_related(attempts_prefetch)
            .get(pk=parsed_id)
        )
        return Response(JobDetailSerializer(job).data, status=status.HTTP_200_OK)


class JobCancelView(APIView):
    """Cancel a queued job or flag a running job for cooperative cancellation."""

    def post(self, request: Request, job_id: str) -> Response:
        """Cancel or request cancellation for a job."""
        parsed_id = _parse_uuid(job_id, "id")
        outcome = cancel_job(parsed_id)
        if outcome == "not_found":
            raise NotFound("Job not found.")
        if outcome == "terminal":
            raise ConflictError("Job is already in a terminal state.")

        attempts_prefetch = Prefetch(
            "attempt_records",
            queryset=Attempt.objects.order_by("generation", "attempt_number", "id"),
        )
        job = (
            Job.objects.select_related("queue")
            .prefetch_related(attempts_prefetch)
            .get(pk=parsed_id)
        )
        return Response(JobDetailSerializer(job).data, status=status.HTTP_200_OK)


class DLQListView(APIView):
    """Inspect dead-letter jobs with filtering, error grouping, and attempt history."""

    def get(self, request: Request) -> Response:
        """List dead jobs with keyset pagination and grouped error summaries."""
        attempts_prefetch = Prefetch(
            "attempt_records",
            queryset=Attempt.objects.order_by("generation", "attempt_number", "id"),
        )
        base_qs = (
            Job.objects.filter(state=JobState.DEAD)
            .select_related("queue")
            .prefetch_related(attempts_prefetch)
            .order_by("-id")
        )

        queue_param = request.query_params.get("queue")
        if queue_param:
            base_qs = base_qs.filter(queue_id=queue_param)

        task_param = request.query_params.get("task")
        if task_param:
            base_qs = base_qs.filter(task=task_param)

        error_param = request.query_params.get("error")
        if error_param:
            base_qs = base_qs.filter(last_error__icontains=error_param)

        group_source = list(base_qs[:1000])
        groups = [g.to_dict() for g in group_dead_errors(group_source)]

        page_qs = base_qs
        cursor_param = request.query_params.get("cursor")
        if cursor_param:
            cursor_uuid = _parse_uuid(cursor_param, "cursor")
            page_qs = page_qs.filter(id__lt=cursor_uuid)

        limit = _parse_page_limit(request.query_params.get("limit"))
        rows = list(page_qs[: limit + 1])
        has_more = len(rows) > limit
        page_rows = rows[:limit]
        next_cursor = str(page_rows[-1].id) if has_more and page_rows else None

        serializer = JobDetailSerializer(page_rows, many=True)
        return Response(
            {
                "results": serializer.data,
                "groups": groups,
                "next_cursor": next_cursor,
                "has_more": has_more,
            },
            status=status.HTTP_200_OK,
        )


class DLQReplayView(APIView):
    """Replay selected dead job IDs or dead jobs matching explicit filters."""

    def post(self, request: Request) -> Response:
        """Safely transition matching dead jobs back to queued."""
        serializer = DLQReplaySerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        data = serializer.validated_data

        if "job_ids" in data:
            replayed_ids = replay_dead_jobs(job_ids=data["job_ids"])
        else:
            filters = data["filters"]
            replayed_ids = replay_dead_jobs(
                queue=filters.get("queue"),
                task=filters.get("task"),
                error=filters.get("error"),
            )

        return Response(
            {
                "replayed_count": len(replayed_ids),
                "replayed_ids": [str(jid) for jid in replayed_ids],
            },
            status=status.HTTP_200_OK,
        )


class ScheduleListCreateView(APIView):
    """List recurring cron schedules or create a new schedule."""

    def get(self, request: Request) -> Response:
        """Return all configured schedules."""
        schedules = Schedule.objects.select_related("queue").order_by("name")
        return Response(
            {"results": ScheduleSerializer(schedules, many=True).data},
            status=status.HTTP_200_OK,
        )

    def post(self, request: Request) -> Response:
        """Create a validated cron schedule."""
        serializer = ScheduleCreateSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        data = serializer.validated_data
        try:
            schedule = create_schedule(
                name=data["name"],
                cron_expression=data["cron_expression"],
                task=data["task"],
                queue=data["queue"],
                payload=data["payload"],
                enabled=data["enabled"],
            )
        except IntegrityError as exc:
            raise ConflictError("A schedule with this name already exists.") from exc
        except (TypeError, ValueError) as exc:
            raise ValidationError({"detail": str(exc)}) from exc

        return Response(ScheduleSerializer(schedule).data, status=status.HTTP_201_CREATED)


class ScheduleDetailView(APIView):
    """Retrieve, update, or delete an existing cron schedule."""

    def get(self, request: Request, schedule_id: str) -> Response:
        """Fetch a schedule by UUID."""
        parsed_id = _parse_uuid(schedule_id, "id")
        try:
            schedule = Schedule.objects.select_related("queue").get(pk=parsed_id)
        except Schedule.DoesNotExist as exc:
            raise NotFound("Schedule not found.") from exc
        return Response(ScheduleSerializer(schedule).data, status=status.HTTP_200_OK)

    def patch(self, request: Request, schedule_id: str) -> Response:
        """Update schedule attributes cleanly."""
        parsed_id = _parse_uuid(schedule_id, "id")
        serializer = ScheduleUpdateSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        data = serializer.validated_data

        kwargs: dict[str, Any] = {}
        for field in ("name", "cron_expression", "task", "queue", "payload", "enabled"):
            if field in data:
                kwargs[field] = data[field]

        try:
            schedule = update_schedule(parsed_id, **kwargs)
        except Schedule.DoesNotExist as exc:
            raise NotFound("Schedule not found.") from exc
        except IntegrityError as exc:
            raise ConflictError("A schedule with this name already exists.") from exc
        except (TypeError, ValueError) as exc:
            raise ValidationError({"detail": str(exc)}) from exc

        return Response(ScheduleSerializer(schedule).data, status=status.HTTP_200_OK)

    def delete(self, request: Request, schedule_id: str) -> Response:
        """Delete a schedule by UUID."""
        parsed_id = _parse_uuid(schedule_id, "id")
        if not delete_schedule(parsed_id):
            raise NotFound("Schedule not found.")
        return Response(status=status.HTTP_204_NO_CONTENT)


class StatsOverviewView(APIView):
    """Aggregated queue, throughput, wait latency percentile, and worker statistics."""

    def get(self, request: Request) -> Response:
        """Return overview metrics for the requested time window using short TTL caching."""
        raw_window = (request.query_params.get("window") or "1h").strip().lower()
        window_s = _STATS_WINDOWS.get(raw_window)
        if window_s is None:
            raise ValidationError(
                {"window": f"Invalid window {raw_window!r}; choose from {sorted(_STATS_WINDOWS)}."}
            )

        cache_key = f"forge:stats_overview:{raw_window}"
        cached = cache.get(cache_key)
        if isinstance(cached, dict):
            return Response(cached, status=status.HTTP_200_OK)

        stats = get_overview_stats(window_s=window_s)
        payload = {"window": raw_window, **stats}
        cache.set(cache_key, payload, timeout=_STATS_CACHE_TTL_S)
        return Response(payload, status=status.HTTP_200_OK)


def metrics_view(request: HttpRequest) -> HttpResponse:
    """Expose Prometheus text exposition metrics at GET /metrics."""
    refresh_gauge_metrics()
    payload, content_type = render_metrics_text()
    return HttpResponse(payload, content_type=content_type, status=200)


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


def _get_annotated_queue(queue_name: str) -> Queue:
    try:
        return Queue.objects.annotate(
            queued_count=Count("jobs", filter=Q(jobs__state=JobState.QUEUED)),
            running_count=Count("jobs", filter=Q(jobs__state=JobState.RUNNING)),
            succeeded_count=Count("jobs", filter=Q(jobs__state=JobState.SUCCEEDED)),
            dead_count=Count("jobs", filter=Q(jobs__state=JobState.DEAD)),
            cancelled_count=Count("jobs", filter=Q(jobs__state=JobState.CANCELLED)),
        ).get(name=queue_name)
    except Queue.DoesNotExist as exc:
        raise NotFound(f"Queue {queue_name!r} not found.") from exc


class QueuePauseView(APIView):
    """Pause consumption for a specific queue."""

    def post(self, request: Request, queue_name: str) -> Response:
        """Mark a queue as paused."""
        if not set_queue_paused(queue_name, paused=True):
            raise NotFound(f"Queue {queue_name!r} not found.")
        return Response(
            QueueSerializer(_get_annotated_queue(queue_name)).data,
            status=status.HTTP_200_OK,
        )


class QueueResumeView(APIView):
    """Resume consumption for a paused queue."""

    def post(self, request: Request, queue_name: str) -> Response:
        """Clear the paused flag for a queue."""
        if not set_queue_paused(queue_name, paused=False):
            raise NotFound(f"Queue {queue_name!r} not found.")
        return Response(
            QueueSerializer(_get_annotated_queue(queue_name)).data,
            status=status.HTTP_200_OK,
        )


class WorkerListView(APIView):
    """List registered TaskForge worker processes and heartbeat metadata."""

    def get(self, request: Request) -> Response:
        """Return workers ordered by most recent heartbeat."""
        workers = Worker.objects.order_by("-last_heartbeat_at", "worker_id")
        return Response(
            {"results": WorkerSerializer(workers, many=True).data},
            status=status.HTTP_200_OK,
        )


_DEMO_VIEWER_USERNAME = "demo_viewer"


class DemoLoginView(APIView):
    """Issue a read-only demo JWT session when demo mode is enabled."""

    permission_classes = [AllowAny]
    throttle_scope = "auth_login"

    def post(self, request: Request) -> Response:
        """Create or fetch the demo viewer user and issue JWT tokens without a password."""
        if not getattr(settings, "TASKFORGE_ENABLE_DEMO", False):
            raise PermissionDenied("Demo mode is disabled.")

        user, created = User.objects.get_or_create(username=_DEMO_VIEWER_USERNAME)
        if created or user.has_usable_password():
            user.set_unusable_password()
            user.save(update_fields=["password"])
        demo_group, _ = Group.objects.get_or_create(name=DEMO_READONLY_GROUP)
        user.groups.add(demo_group)

        refresh = RefreshToken.for_user(user)
        return Response(
            {
                "access": str(refresh.access_token),
                "refresh": str(refresh),
                "user": {
                    "id": user.pk,
                    "username": user.username,
                    "is_demo": True,
                },
            },
            status=status.HTTP_200_OK,
        )


class DemoBurstView(APIView):
    """Enqueue a curated 500-job mixed workload for interactive dashboard demonstrations."""

    permission_classes = [IsAuthenticated]
    throttle_scope = "demo_burst"

    def post(self, request: Request) -> Response:
        """Enqueue 500 mixed jobs (success, failing, delayed, slow) in one transaction."""
        if not getattr(settings, "TASKFORGE_ENABLE_DEMO", False):
            raise PermissionDenied("Demo mode is disabled.")

        succeeded_count = 320
        failing_count = 60
        delayed_count = 60
        slow_count = 60

        with transaction.atomic():
            for idx in range(succeeded_count):
                if idx % 2 == 0:
                    enqueue(
                        "send_email",
                        {"to": f"user{idx}@demo.taskforge.local", "subject": "Digest"},
                        queue="emails",
                        priority=5 if idx % 10 == 0 else 0,
                    )
                else:
                    enqueue(
                        "resize_image",
                        {"image_id": f"img-{idx}", "width": 800, "height": 600},
                        queue="default",
                    )

            for idx in range(failing_count):
                if idx % 2 == 0:
                    enqueue(
                        "flaky",
                        {"fail_until_attempt": 99, "batch": idx},
                        queue="default",
                        max_attempts=2,
                    )
                else:
                    enqueue(
                        "send_email",
                        {"to": f"invalid-address-{idx}"},
                        queue="emails",
                        max_attempts=2,
                    )

            for idx in range(delayed_count):
                enqueue(
                    "send_email",
                    {"to": f"scheduled{idx}@demo.taskforge.local", "subject": "Reminder"},
                    queue="emails",
                    delay_seconds=float(15 + (idx % 75)),
                )

            for idx in range(slow_count):
                enqueue(
                    "slow",
                    {"duration_s": 0.4, "batch": idx},
                    queue="critical" if idx % 3 == 0 else "default",
                )

        total = succeeded_count + failing_count + delayed_count + slow_count
        return Response(
            {
                "enqueued_count": total,
                "breakdown": {
                    "succeeded_tasks": succeeded_count,
                    "failing_tasks": failing_count,
                    "delayed_tasks": delayed_count,
                    "slow_tasks": slow_count,
                },
            },
            status=status.HTTP_201_CREATED,
        )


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
