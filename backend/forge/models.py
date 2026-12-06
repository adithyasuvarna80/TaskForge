"""PostgreSQL data models for the TaskForge core queue engine."""

from __future__ import annotations

from django.contrib.postgres.fields import ArrayField
from django.db import models
from django.db.models import F, Q
from django.utils import timezone

from forge.ids import uuid7


class JobState(models.TextChoices):
    """Canonical lifecycle states for a TaskForge job."""

    QUEUED = "queued", "Queued"
    RUNNING = "running", "Running"
    SUCCEEDED = "succeeded", "Succeeded"
    DEAD = "dead", "Dead"
    CANCELLED = "cancelled", "Cancelled"


class AttemptOutcome(models.TextChoices):
    """Execution outcomes recorded for an individual job attempt."""

    RUNNING = "running", "Running"
    SUCCEEDED = "succeeded", "Succeeded"
    FAILED = "failed", "Failed"
    TIMED_OUT = "timed_out", "Timed Out"
    LOST = "lost", "Lost"
    CANCELLED = "cancelled", "Cancelled"


class WorkerStatus(models.TextChoices):
    """Operational lifecycle statuses for worker processes."""

    ACTIVE = "active", "Active"
    DRAINING = "draining", "Draining"
    OFFLINE = "offline", "Offline"


class Queue(models.Model):
    """Named job queue with pause control and default execution policies."""

    name = models.CharField(max_length=128, primary_key=True)
    paused = models.BooleanField(default=False)
    default_max_attempts = models.PositiveIntegerField(default=3)
    default_timeout_s = models.PositiveIntegerField(default=300)
    default_priority = models.IntegerField(default=0)
    created_at = models.DateTimeField(default=timezone.now)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "forge_queue"
        constraints = [
            models.CheckConstraint(
                condition=Q(default_max_attempts__gte=1),
                name="chk_queue_default_max_attempts_gte_1",
            ),
            models.CheckConstraint(
                condition=Q(default_timeout_s__gte=1),
                name="chk_queue_default_timeout_s_gte_1",
            ),
        ]

    def __str__(self) -> str:
        return self.name


class Job(models.Model):
    """Durable background job persisted in PostgreSQL."""

    id = models.UUIDField(primary_key=True, default=uuid7, editable=False)
    queue = models.ForeignKey(
        Queue,
        on_delete=models.PROTECT,
        to_field="name",
        db_column="queue",
        related_name="jobs",
    )
    task = models.CharField(max_length=255)
    payload = models.JSONField(default=dict)
    state = models.CharField(
        max_length=32,
        choices=JobState.choices,
        default=JobState.QUEUED,
    )
    priority = models.IntegerField(default=0)
    run_at = models.DateTimeField(default=timezone.now)
    attempts = models.PositiveIntegerField(default=0)
    replay_count = models.PositiveIntegerField(default=0)
    max_attempts = models.PositiveIntegerField(default=3)
    timeout_s = models.PositiveIntegerField(default=300)
    idempotency_key = models.CharField(max_length=255, null=True, blank=True)  # noqa: DJ001
    worker_id = models.CharField(max_length=255, null=True, blank=True)  # noqa: DJ001
    lease_expires_at = models.DateTimeField(null=True, blank=True)
    last_error = models.TextField(null=True, blank=True)  # noqa: DJ001
    result = models.JSONField(null=True, blank=True)
    cancel_requested = models.BooleanField(default=False)
    created_at = models.DateTimeField(default=timezone.now)
    started_at = models.DateTimeField(null=True, blank=True)
    finished_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "forge_job"
        constraints = [
            models.CheckConstraint(
                condition=Q(state__in=JobState.values),
                name="chk_job_valid_state",
            ),
            models.CheckConstraint(
                condition=Q(attempts__gte=0),
                name="chk_job_attempts_gte_0",
            ),
            models.CheckConstraint(
                condition=Q(replay_count__gte=0),
                name="chk_job_replay_count_gte_0",
            ),
            models.CheckConstraint(
                condition=Q(max_attempts__gte=1),
                name="chk_job_max_attempts_gte_1",
            ),
            models.CheckConstraint(
                condition=Q(timeout_s__gte=1),
                name="chk_job_timeout_s_gte_1",
            ),
            models.UniqueConstraint(
                fields=["queue", "idempotency_key"],
                condition=Q(idempotency_key__isnull=False),
                name="uq_job_queue_idempotency",
            ),
        ]
        indexes = [
            models.Index(
                fields=["-priority", "run_at", "id"],
                condition=Q(state=JobState.QUEUED),
                name="idx_job_ready",
            ),
            models.Index(
                fields=["lease_expires_at"],
                condition=Q(state=JobState.RUNNING),
                name="idx_job_running_lease",
            ),
            models.Index(
                fields=["state", "-created_at"],
                name="idx_job_state_created",
            ),
            models.Index(
                fields=["queue", "state", "-id"],
                name="idx_job_queue_state_id",
            ),
            models.Index(
                fields=["task", "state"],
                name="idx_job_task_state",
            ),
        ]

    def __str__(self) -> str:
        return f"{self.task} ({self.id})"


class Attempt(models.Model):
    """Immutable audit record for each job execution attempt."""

    id = models.BigAutoField(primary_key=True)
    job = models.ForeignKey(
        Job,
        on_delete=models.CASCADE,
        related_name="attempt_records",
    )
    attempt_number = models.PositiveIntegerField()
    generation = models.PositiveIntegerField(default=0)
    worker_id = models.CharField(max_length=255)
    started_at = models.DateTimeField(default=timezone.now)
    finished_at = models.DateTimeField(null=True, blank=True)
    duration_ms = models.PositiveIntegerField(null=True, blank=True)
    outcome = models.CharField(
        max_length=32,
        choices=AttemptOutcome.choices,
        default=AttemptOutcome.RUNNING,
    )
    error = models.TextField(null=True, blank=True)  # noqa: DJ001
    traceback = models.TextField(null=True, blank=True)  # noqa: DJ001
    retry_delay_s = models.FloatField(null=True, blank=True)

    class Meta:
        db_table = "forge_attempt"
        constraints = [
            models.UniqueConstraint(
                fields=["job", "generation", "attempt_number"],
                name="uq_attempt_job_generation_number",
            ),
            models.CheckConstraint(
                condition=Q(attempt_number__gte=1),
                name="chk_attempt_number_gte_1",
            ),
            models.CheckConstraint(
                condition=Q(generation__gte=0),
                name="chk_attempt_generation_gte_0",
            ),
            models.CheckConstraint(
                condition=Q(outcome__in=AttemptOutcome.values),
                name="chk_attempt_valid_outcome",
            ),
            models.CheckConstraint(
                condition=Q(duration_ms__isnull=True) | Q(duration_ms__gte=0),
                name="chk_attempt_duration_ms_gte_0",
            ),
            models.CheckConstraint(
                condition=Q(retry_delay_s__isnull=True) | Q(retry_delay_s__gte=0.0),
                name="chk_attempt_retry_delay_s_gte_0",
            ),
        ]

    def __str__(self) -> str:
        return f"Attempt {self.attempt_number} for {self.job_id}"


class Worker(models.Model):
    """Registered worker process and its latest heartbeat state."""

    worker_id = models.CharField(max_length=255, primary_key=True)
    hostname = models.CharField(max_length=255)
    pid = models.PositiveIntegerField()
    queues = ArrayField(models.CharField(max_length=128), default=list)
    concurrency = models.PositiveIntegerField(default=1)
    active_jobs = models.PositiveIntegerField(default=0)
    status = models.CharField(
        max_length=32,
        choices=WorkerStatus.choices,
        default=WorkerStatus.ACTIVE,
    )
    last_heartbeat_at = models.DateTimeField(default=timezone.now)
    started_at = models.DateTimeField(default=timezone.now)

    class Meta:
        db_table = "forge_worker"
        constraints = [
            models.CheckConstraint(
                condition=Q(status__in=WorkerStatus.values),
                name="chk_worker_valid_status",
            ),
            models.CheckConstraint(
                condition=Q(pid__gte=1),
                name="chk_worker_pid_gte_1",
            ),
            models.CheckConstraint(
                condition=Q(concurrency__gte=1),
                name="chk_worker_concurrency_gte_1",
            ),
            models.CheckConstraint(
                condition=Q(active_jobs__gte=0) & Q(active_jobs__lte=F("concurrency")),
                name="chk_worker_active_jobs_within_concurrency",
            ),
        ]

    def __str__(self) -> str:
        return self.worker_id


class Schedule(models.Model):
    """Recurring cron schedule managed by the leader-elected scheduler."""

    id = models.UUIDField(primary_key=True, default=uuid7, editable=False)
    name = models.CharField(max_length=255, unique=True)
    cron_expression = models.CharField(max_length=128)
    task = models.CharField(max_length=255)
    queue = models.ForeignKey(
        Queue,
        on_delete=models.PROTECT,
        to_field="name",
        db_column="queue",
        related_name="schedules",
    )
    payload = models.JSONField(default=dict)
    enabled = models.BooleanField(default=True)
    last_run_at = models.DateTimeField(null=True, blank=True)
    next_run_at = models.DateTimeField()
    created_at = models.DateTimeField(default=timezone.now)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "forge_schedule"
        indexes = [
            models.Index(
                fields=["next_run_at"],
                condition=Q(enabled=True),
                name="idx_schedule_due",
            ),
        ]

    def __str__(self) -> str:
        return self.name
