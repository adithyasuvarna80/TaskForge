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
from forge.models import Job, Queue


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
