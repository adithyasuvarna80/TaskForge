"""DRF serializers for TaskForge REST API v1."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from django.contrib.auth.models import AbstractBaseUser
from rest_framework import serializers
from rest_framework_simplejwt.serializers import TokenObtainPairSerializer

from api.models import APIKey
from api.permissions import is_demo_user
from forge.models import Attempt, Job, Queue, Schedule, Worker
from forge.scheduler.cron import compute_next_run_at, validate_cron_expression


class AwareDateTimeField(serializers.DateTimeField):
    """DateTimeField requiring an explicit timezone offset and normalizing to UTC."""

    def to_internal_value(self, value: Any) -> datetime:
        if isinstance(value, str):
            try:
                parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            except ValueError:
                pass
            else:
                if parsed.tzinfo is None or parsed.utcoffset() is None:
                    raise serializers.ValidationError("run_at must include a timezone offset.")
        elif isinstance(value, datetime):
            if value.tzinfo is None or value.utcoffset() is None:
                raise serializers.ValidationError("run_at must be timezone-aware.")

        result = super().to_internal_value(value)
        if result.tzinfo is None or result.utcoffset() is None:
            raise serializers.ValidationError("run_at must be timezone-aware.")
        return result.astimezone(UTC)


class JobEnqueueSerializer(serializers.Serializer[dict[str, Any]]):
    """Validate single job enqueue request payloads."""

    task = serializers.CharField(max_length=255, allow_blank=False, trim_whitespace=True)
    payload = serializers.DictField(required=False, default=dict)
    queue = serializers.CharField(
        max_length=128,
        required=False,
        default="default",
        allow_blank=False,
        trim_whitespace=True,
    )
    priority = serializers.IntegerField(required=False, allow_null=True, default=None)
    run_at = AwareDateTimeField(required=False, allow_null=True, default=None)
    delay_seconds = serializers.FloatField(
        required=False,
        allow_null=True,
        min_value=0.0,
        default=None,
    )
    max_attempts = serializers.IntegerField(
        required=False,
        allow_null=True,
        min_value=1,
        default=None,
    )
    timeout_s = serializers.IntegerField(
        required=False,
        allow_null=True,
        min_value=1,
        default=None,
    )
    idempotency_key = serializers.CharField(
        max_length=255,
        required=False,
        allow_null=True,
        allow_blank=False,
        default=None,
    )

    def validate_payload(self, value: dict[str, Any]) -> dict[str, Any]:
        """Ensure payload is strictly JSON-serializable without NaN/Infinity."""
        try:
            json.dumps(value, allow_nan=False)
        except (TypeError, ValueError) as exc:
            raise serializers.ValidationError("Payload must be valid JSON.") from exc
        return value

    def validate(self, attrs: dict[str, Any]) -> dict[str, Any]:
        """Reject mutually exclusive scheduling parameters."""
        if attrs.get("run_at") is not None and attrs.get("delay_seconds") is not None:
            raise serializers.ValidationError("Provide either run_at or delay_seconds, not both.")
        return attrs


class BulkJobEnqueueSerializer(serializers.Serializer[dict[str, Any]]):
    """Validate bulk job enqueue requests (1 to 1,000 jobs)."""

    jobs = serializers.ListField(
        child=JobEnqueueSerializer(),
        min_length=1,
        max_length=1000,
    )


class AttemptSerializer(serializers.ModelSerializer[Attempt]):
    """Read serializer for immutable Attempt execution history records."""

    class Meta:
        model = Attempt
        fields = [
            "id",
            "attempt_number",
            "generation",
            "worker_id",
            "started_at",
            "finished_at",
            "duration_ms",
            "outcome",
            "error",
            "traceback",
            "retry_delay_s",
        ]
        read_only_fields = fields


class JobSerializer(serializers.ModelSerializer[Job]):
    """Read serializer for Job records."""

    queue = serializers.CharField(source="queue_id", read_only=True)

    class Meta:
        model = Job
        fields = [
            "id",
            "queue",
            "task",
            "payload",
            "state",
            "priority",
            "run_at",
            "attempts",
            "replay_count",
            "max_attempts",
            "timeout_s",
            "idempotency_key",
            "worker_id",
            "lease_expires_at",
            "last_error",
            "result",
            "cancel_requested",
            "created_at",
            "started_at",
            "finished_at",
        ]
        read_only_fields = fields


class JobDetailSerializer(JobSerializer):
    """Detailed Job serializer including complete ordered attempt history."""

    attempt_history = AttemptSerializer(source="attempt_records", many=True, read_only=True)

    class Meta(JobSerializer.Meta):
        fields = [*JobSerializer.Meta.fields, "attempt_history"]
        read_only_fields = fields


class DLQReplayFiltersSerializer(serializers.Serializer[dict[str, Any]]):
    """Validate optional filters for bulk DLQ replay."""

    queue = serializers.CharField(max_length=128, required=False, allow_blank=False)
    task = serializers.CharField(max_length=255, required=False, allow_blank=False)
    error = serializers.CharField(max_length=255, required=False, allow_blank=False)
    all = serializers.BooleanField(required=False, default=False)


class DLQReplaySerializer(serializers.Serializer[dict[str, Any]]):
    """Validate selected-ID or filtered bulk DLQ replay requests."""

    job_ids = serializers.ListField(
        child=serializers.UUIDField(),
        min_length=1,
        max_length=1000,
        required=False,
    )
    filters = DLQReplayFiltersSerializer(required=False)

    def validate(self, attrs: dict[str, Any]) -> dict[str, Any]:
        """Require exactly one of non-empty job_ids or non-empty filters/all=True."""
        has_ids = "job_ids" in attrs
        has_filters = "filters" in attrs
        if has_ids and has_filters:
            raise serializers.ValidationError("Provide either job_ids or filters, not both.")
        if not has_ids and not has_filters:
            raise serializers.ValidationError(
                "Provide either job_ids or filters to replay dead jobs."
            )
        if has_filters:
            f = attrs["filters"]
            has_criteria = any(f.get(k) for k in ("queue", "task", "error")) or bool(f.get("all"))
            if not has_criteria:
                raise serializers.ValidationError(
                    "filters must specify queue, task, error, or all=true."
                )
        return attrs


class ScheduleCreateSerializer(serializers.Serializer[dict[str, Any]]):
    """Validate schedule creation requests."""

    name = serializers.CharField(max_length=255, allow_blank=False, trim_whitespace=True)
    cron_expression = serializers.CharField(max_length=128, allow_blank=False, trim_whitespace=True)
    task = serializers.CharField(max_length=255, allow_blank=False, trim_whitespace=True)
    queue = serializers.CharField(
        max_length=128,
        required=False,
        default="default",
        allow_blank=False,
        trim_whitespace=True,
    )
    payload = serializers.DictField(required=False, default=dict)
    enabled = serializers.BooleanField(required=False, default=True)

    def validate_cron_expression(self, value: str) -> str:
        """Validate 5-field cron syntax via forge.scheduler.cron."""
        try:
            return validate_cron_expression(value)
        except ValueError as exc:
            raise serializers.ValidationError(str(exc)) from exc

    def validate_payload(self, value: dict[str, Any]) -> dict[str, Any]:
        """Reject non-JSON values such as NaN/Infinity."""
        try:
            json.dumps(value, allow_nan=False)
        except (TypeError, ValueError) as exc:
            raise serializers.ValidationError("Payload must be valid JSON.") from exc
        return value


class ScheduleUpdateSerializer(serializers.Serializer[dict[str, Any]]):
    """Validate partial schedule update requests."""

    name = serializers.CharField(
        max_length=255, required=False, allow_blank=False, trim_whitespace=True
    )
    cron_expression = serializers.CharField(
        max_length=128, required=False, allow_blank=False, trim_whitespace=True
    )
    task = serializers.CharField(
        max_length=255, required=False, allow_blank=False, trim_whitespace=True
    )
    queue = serializers.CharField(
        max_length=128, required=False, allow_blank=False, trim_whitespace=True
    )
    payload = serializers.DictField(required=False)
    enabled = serializers.BooleanField(required=False)

    def validate_cron_expression(self, value: str) -> str:
        """Validate 5-field cron syntax via forge.scheduler.cron."""
        try:
            return validate_cron_expression(value)
        except ValueError as exc:
            raise serializers.ValidationError(str(exc)) from exc

    def validate_payload(self, value: dict[str, Any]) -> dict[str, Any]:
        """Reject non-JSON values such as NaN/Infinity."""
        try:
            json.dumps(value, allow_nan=False)
        except (TypeError, ValueError) as exc:
            raise serializers.ValidationError("Payload must be valid JSON.") from exc
        return value


class ScheduleSerializer(serializers.ModelSerializer[Schedule]):
    """Read serializer for Schedule definitions."""

    queue = serializers.CharField(source="queue_id", read_only=True)
    next_runs = serializers.SerializerMethodField()

    class Meta:
        model = Schedule
        fields = [
            "id",
            "name",
            "cron_expression",
            "task",
            "queue",
            "payload",
            "enabled",
            "last_run_at",
            "next_run_at",
            "next_runs",
            "created_at",
            "updated_at",
        ]
        read_only_fields = fields

    def get_next_runs(self, obj: Schedule) -> list[str]:
        """Compute the next three UTC scheduled execution timestamps."""
        runs: list[str] = []
        cursor = datetime.now(tz=UTC)
        try:
            for _ in range(3):
                cursor = compute_next_run_at(obj.cron_expression, after=cursor)
                runs.append(cursor.isoformat())
        except ValueError:
            return []
        return runs


class WorkerSerializer(serializers.ModelSerializer[Worker]):
    """Read-only serializer for registered TaskForge workers."""

    class Meta:
        model = Worker
        fields = [
            "worker_id",
            "hostname",
            "pid",
            "queues",
            "concurrency",
            "active_jobs",
            "status",
            "last_heartbeat_at",
            "started_at",
        ]
        read_only_fields = fields


class QueueSerializer(serializers.ModelSerializer[Queue]):
    """Serializer for Queue configuration and aggregated job counts."""

    counts = serializers.SerializerMethodField()

    class Meta:
        model = Queue
        fields = [
            "name",
            "paused",
            "default_max_attempts",
            "default_timeout_s",
            "default_priority",
            "created_at",
            "updated_at",
            "counts",
        ]
        read_only_fields = fields

    def get_counts(self, obj: Queue) -> dict[str, int]:
        """Return pre-annotated per-state counts from the queryset."""
        return {
            "queued": int(getattr(obj, "queued_count", 0)),
            "running": int(getattr(obj, "running_count", 0)),
            "succeeded": int(getattr(obj, "succeeded_count", 0)),
            "dead": int(getattr(obj, "dead_count", 0)),
            "cancelled": int(getattr(obj, "cancelled_count", 0)),
        }


class APIKeyCreateSerializer(serializers.Serializer[dict[str, Any]]):
    """Validate API key creation requests."""

    name = serializers.CharField(max_length=255, allow_blank=False, trim_whitespace=True)


class APIKeySerializer(serializers.ModelSerializer[APIKey]):
    """Read-only APIKey serializer (never exposes key_hash or raw key)."""

    class Meta:
        model = APIKey
        fields = ["id", "name", "prefix", "revoked_at", "last_used_at", "created_at"]
        read_only_fields = fields


class TaskForgeTokenObtainPairSerializer(TokenObtainPairSerializer):
    """JWT login serializer returning access/refresh tokens plus user metadata."""

    def validate(self, attrs: dict[str, Any]) -> dict[str, Any]:
        payload: dict[str, Any] = dict(super().validate(attrs))
        user: AbstractBaseUser | None = self.user
        payload["user"] = {
            "id": getattr(user, "pk", None),
            "username": getattr(user, "username", ""),
            "is_demo": is_demo_user(user),
        }
        return payload
