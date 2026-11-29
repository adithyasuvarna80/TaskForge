"""Database models for the TaskForge control-plane API."""

from __future__ import annotations

from datetime import UTC, datetime

from django.conf import settings
from django.db import models
from django.utils import timezone

from forge.ids import uuid7


class APIKey(models.Model):
    """Hashed application API key (`tf_live_...`) for producer authentication."""

    id = models.UUIDField(primary_key=True, default=uuid7, editable=False)
    name = models.CharField(max_length=255)
    prefix = models.CharField(max_length=24, db_index=True)
    key_hash = models.CharField(max_length=64, unique=True)
    revoked_at = models.DateTimeField(null=True, blank=True)
    last_used_at = models.DateTimeField(null=True, blank=True)
    created_at = models.DateTimeField(default=timezone.now)
    created_by = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="api_keys",
    )

    class Meta:
        db_table = "api_apikey"

    def __str__(self) -> str:
        return f"{self.name} ({self.prefix})"

    def revoke(self) -> None:
        """Mark this API key as revoked using UTC time."""
        if self.revoked_at is None:
            self.revoked_at = datetime.now(tz=UTC)
            self.save(update_fields=["revoked_at"])
