"""API URL routing for TaskForge v1 endpoints."""

from __future__ import annotations

from django.urls import URLPattern, path

from api.views import (
    APIKeyListCreateView,
    APIKeyRevokeView,
    DemoBurstView,
    DemoLoginView,
    DLQListView,
    DLQReplayView,
    JobBulkCreateView,
    JobCancelView,
    JobDetailView,
    JobListCreateView,
    JobRetryView,
    QueueListView,
    QueuePauseView,
    QueueResumeView,
    ScheduleDetailView,
    ScheduleListCreateView,
    StatsOverviewView,
    TaskForgeTokenObtainPairView,
    TaskForgeTokenRefreshView,
    WorkerListView,
)

urlpatterns: list[URLPattern] = [
    path("v1/stats/overview", StatsOverviewView.as_view(), name="stats-overview"),
    path("v1/jobs", JobListCreateView.as_view(), name="jobs-list-create"),
    path("v1/jobs/bulk", JobBulkCreateView.as_view(), name="jobs-bulk-create"),
    path("v1/jobs/<str:job_id>", JobDetailView.as_view(), name="jobs-detail"),
    path("v1/jobs/<str:job_id>/retry", JobRetryView.as_view(), name="jobs-retry"),
    path("v1/jobs/<str:job_id>/cancel", JobCancelView.as_view(), name="jobs-cancel"),
    path("v1/dlq", DLQListView.as_view(), name="dlq-list"),
    path("v1/dlq/replay", DLQReplayView.as_view(), name="dlq-replay"),
    path("v1/schedules", ScheduleListCreateView.as_view(), name="schedules-list-create"),
    path("v1/schedules/<str:schedule_id>", ScheduleDetailView.as_view(), name="schedules-detail"),
    path("v1/queues", QueueListView.as_view(), name="queues-list"),
    path("v1/queues/<str:queue_name>/pause", QueuePauseView.as_view(), name="queues-pause"),
    path("v1/queues/<str:queue_name>/resume", QueueResumeView.as_view(), name="queues-resume"),
    path("v1/workers", WorkerListView.as_view(), name="workers-list"),
    path("v1/auth/login", TaskForgeTokenObtainPairView.as_view(), name="auth-login"),
    path("v1/auth/demo-login", DemoLoginView.as_view(), name="auth-demo-login"),
    path("v1/auth/refresh", TaskForgeTokenRefreshView.as_view(), name="auth-refresh"),
    path("v1/demo/burst", DemoBurstView.as_view(), name="demo-burst"),
    path("v1/api-keys", APIKeyListCreateView.as_view(), name="api-keys-list-create"),
    path("v1/api-keys/<str:key_id>/revoke", APIKeyRevokeView.as_view(), name="api-keys-revoke"),
]
